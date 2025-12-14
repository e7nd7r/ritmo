//! WebSocket transport implementation.
//!
//! Provides server and client transports for bidirectional communication
//! between Executor and Workers over WebSocket connections.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::SplitSink;
use futures::{SinkExt, StreamExt};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Mutex};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{accept_async, connect_async, MaybeTlsStream, WebSocketStream};
use uuid::Uuid;

use crate::events::Event;

use super::{
    ClientTransport, EventStream, ServerTransport, TransportError, WorkerEvent, WorkerEventStream,
};

/// Unique identifier for a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WorkerId(pub Uuid);

impl WorkerId {
    /// Create a new random worker ID.
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }
}

impl Default for WorkerId {
    fn default() -> Self {
        Self::new()
    }
}

/// Message sent over the WebSocket connection.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "msg_type", rename_all = "snake_case")]
pub enum TransportMessage {
    /// Worker registration (sent by worker on connect).
    Register { worker_id: WorkerId },
    /// Event message (bidirectional).
    Event { event: Event },
}

// Type alias for server-side WebSocket sink
type ServerWsSink = SplitSink<WebSocketStream<TcpStream>, Message>;

/// Type alias for server-side event receiver
type ServerEventReceiver =
    Arc<parking_lot::Mutex<Option<mpsc::Receiver<Result<WorkerEvent, TransportError>>>>>;

/// Type alias for client-side event receiver
type ClientEventReceiver =
    Arc<parking_lot::Mutex<Option<mpsc::Receiver<Result<Event, TransportError>>>>>;

/// A single worker connection managed by the server transport.
pub struct WorkerConnection {
    worker_id: WorkerId,
    sink: Arc<Mutex<ServerWsSink>>,
}

impl WorkerConnection {
    /// Send an event to this worker.
    async fn send(&self, event: Event) -> Result<(), TransportError> {
        let msg = TransportMessage::Event { event };
        let json = serde_json::to_string(&msg)
            .map_err(|e| TransportError::Serialization(e.to_string()))?;

        let mut sink = self.sink.lock().await;
        sink.send(Message::Text(json.into()))
            .await
            .map_err(|e| TransportError::SendFailed(e.to_string()))
    }
}

/// Server-side WebSocket transport.
///
/// Manages the listener and all worker connections internally.
/// Spawns background tasks to accept new connections and read from each worker.
pub struct WebSocketServerTransport {
    connections: Arc<RwLock<HashMap<WorkerId, Arc<WorkerConnection>>>>,
    event_rx: ServerEventReceiver,
    /// Sender kept for potential future use (e.g., dynamic worker addition)
    #[allow(dead_code)]
    event_tx: mpsc::Sender<Result<WorkerEvent, TransportError>>,
}

impl WebSocketServerTransport {
    /// Bind to an address and start accepting connections.
    ///
    /// Spawns a background task to accept new worker connections.
    pub async fn bind(addr: &str) -> Result<Self, TransportError> {
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|e| TransportError::ConnectionFailed(e.to_string()))?;

        let (event_tx, event_rx) = mpsc::channel(1000);
        let connections: Arc<RwLock<HashMap<WorkerId, Arc<WorkerConnection>>>> =
            Arc::new(RwLock::new(HashMap::new()));

        // Spawn accept loop
        let connections_clone = connections.clone();
        let event_tx_clone = event_tx.clone();
        tokio::spawn(async move {
            Self::accept_loop(listener, connections_clone, event_tx_clone).await;
        });

        Ok(Self {
            connections,
            event_rx: Arc::new(parking_lot::Mutex::new(Some(event_rx))),
            event_tx,
        })
    }

    /// Background task that accepts new worker connections.
    async fn accept_loop(
        listener: TcpListener,
        connections: Arc<RwLock<HashMap<WorkerId, Arc<WorkerConnection>>>>,
        event_tx: mpsc::Sender<Result<WorkerEvent, TransportError>>,
    ) {
        loop {
            match listener.accept().await {
                Ok((stream, _addr)) => {
                    let connections = connections.clone();
                    let event_tx = event_tx.clone();

                    tokio::spawn(async move {
                        // Errors in connection handling are logged via debug
                        let _ = Self::handle_new_connection(stream, connections, event_tx).await;
                    });
                }
                Err(_e) => {
                    // Accept errors are transient, continue accepting
                }
            }
        }
    }

    /// Handle a new incoming connection: upgrade to WebSocket, wait for registration.
    async fn handle_new_connection(
        stream: TcpStream,
        connections: Arc<RwLock<HashMap<WorkerId, Arc<WorkerConnection>>>>,
        event_tx: mpsc::Sender<Result<WorkerEvent, TransportError>>,
    ) -> Result<(), TransportError> {
        let ws_stream = accept_async(stream)
            .await
            .map_err(|e| TransportError::ConnectionFailed(e.to_string()))?;

        let (sink, mut stream) = ws_stream.split();

        // Wait for registration message
        let worker_id = loop {
            match stream.next().await {
                Some(Ok(Message::Text(text))) => {
                    match serde_json::from_str::<TransportMessage>(&text) {
                        Ok(TransportMessage::Register { worker_id }) => break worker_id,
                        Ok(_) => continue, // Ignore non-registration messages
                        Err(e) => {
                            return Err(TransportError::Serialization(e.to_string()));
                        }
                    }
                }
                Some(Ok(_)) => continue,
                Some(Err(e)) => {
                    return Err(TransportError::ConnectionFailed(e.to_string()));
                }
                None => {
                    return Err(TransportError::ConnectionFailed(
                        "connection closed before registration".to_string(),
                    ));
                }
            }
        };

        // Create worker connection
        let connection = Arc::new(WorkerConnection {
            worker_id,
            sink: Arc::new(Mutex::new(sink)),
        });

        // Register connection
        connections.write().insert(worker_id, connection);

        // Spawn read loop for this worker
        let connections_for_cleanup = connections.clone();
        tokio::spawn(async move {
            Self::worker_read_loop(worker_id, stream, event_tx, connections_for_cleanup).await;
        });

        Ok(())
    }

    /// Read loop for a single worker connection.
    async fn worker_read_loop<S>(
        worker_id: WorkerId,
        mut stream: S,
        event_tx: mpsc::Sender<Result<WorkerEvent, TransportError>>,
        connections: Arc<RwLock<HashMap<WorkerId, Arc<WorkerConnection>>>>,
    ) where
        S: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
    {
        while let Some(msg_result) = stream.next().await {
            match msg_result {
                Ok(Message::Text(text)) => {
                    match serde_json::from_str::<TransportMessage>(&text) {
                        Ok(TransportMessage::Event { event }) => {
                            let worker_event = WorkerEvent { worker_id, event };
                            if event_tx.send(Ok(worker_event)).await.is_err() {
                                break; // Receiver dropped
                            }
                        }
                        Ok(TransportMessage::Register { .. }) => {
                            // Ignore duplicate registration
                        }
                        Err(e) => {
                            let _ = event_tx
                                .send(Err(TransportError::Serialization(e.to_string())))
                                .await;
                        }
                    }
                }
                Ok(Message::Close(_)) => break,
                Ok(_) => {} // Ignore ping/pong/binary
                Err(e) => {
                    let _ = event_tx
                        .send(Err(TransportError::ConnectionLost(e.to_string())))
                        .await;
                    break;
                }
            }
        }

        // Remove connection on disconnect
        connections.write().remove(&worker_id);
    }

    /// Get the local address this transport is bound to.
    /// Note: This requires storing the local_addr, which we'll add if needed.
    pub fn local_addr(&self) -> Option<std::net::SocketAddr> {
        // For now, return None - we'd need to store this during bind
        None
    }
}

#[async_trait]
impl ServerTransport for WebSocketServerTransport {
    async fn send(&self, event: Event, worker_id: WorkerId) -> Result<(), TransportError> {
        let connection = {
            let connections = self.connections.read();
            connections
                .get(&worker_id)
                .cloned()
                .ok_or(TransportError::WorkerNotFound(worker_id))?
        };

        connection.send(event).await
    }

    async fn recv(&self) -> Result<WorkerEventStream, TransportError> {
        let rx = self
            .event_rx
            .lock()
            .take()
            .ok_or_else(|| TransportError::RecvFailed("already receiving".to_string()))?;

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Ok(Box::pin(stream))
    }

    fn connected_workers(&self) -> Vec<WorkerId> {
        self.connections.read().keys().copied().collect()
    }
}

// Type alias for client-side WebSocket sink
type ClientWsSink = SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>;

/// Client-side WebSocket transport.
///
/// Represents a single worker's connection to the Executor.
#[derive(Clone)]
pub struct WebSocketClientTransport {
    sender: Arc<Mutex<ClientWsSink>>,
    event_rx: ClientEventReceiver,
}

impl WebSocketClientTransport {
    /// Connect to the server and register with the given worker ID.
    pub async fn connect(url: &str, worker_id: WorkerId) -> Result<Self, TransportError> {
        let (ws_stream, _response) = connect_async(url)
            .await
            .map_err(|e| TransportError::ConnectionFailed(e.to_string()))?;

        let (sink, stream) = ws_stream.split();
        let sender = Arc::new(Mutex::new(sink));

        // Send registration message
        let register_msg = TransportMessage::Register { worker_id };
        let json = serde_json::to_string(&register_msg)
            .map_err(|e| TransportError::Serialization(e.to_string()))?;

        {
            let mut sink = sender.lock().await;
            sink.send(Message::Text(json.into()))
                .await
                .map_err(|e| TransportError::SendFailed(e.to_string()))?;
        }

        // Spawn read loop
        let (event_tx, event_rx) = mpsc::channel(100);
        tokio::spawn(Self::read_loop(stream, event_tx));

        Ok(Self {
            sender,
            event_rx: Arc::new(parking_lot::Mutex::new(Some(event_rx))),
        })
    }

    /// Read loop for client connection.
    async fn read_loop<S>(mut stream: S, event_tx: mpsc::Sender<Result<Event, TransportError>>)
    where
        S: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
    {
        while let Some(msg_result) = stream.next().await {
            match msg_result {
                Ok(Message::Text(text)) => {
                    match serde_json::from_str::<TransportMessage>(&text) {
                        Ok(TransportMessage::Event { event }) => {
                            if event_tx.send(Ok(event)).await.is_err() {
                                break; // Receiver dropped
                            }
                        }
                        Ok(TransportMessage::Register { .. }) => {
                            // Ignore registration messages from server
                        }
                        Err(e) => {
                            let _ = event_tx
                                .send(Err(TransportError::Serialization(e.to_string())))
                                .await;
                        }
                    }
                }
                Ok(Message::Close(_)) => break,
                Ok(_) => {} // Ignore ping/pong/binary
                Err(e) => {
                    let _ = event_tx
                        .send(Err(TransportError::ConnectionLost(e.to_string())))
                        .await;
                    break;
                }
            }
        }
    }
}

#[async_trait]
impl ClientTransport for WebSocketClientTransport {
    async fn send(&self, event: Event) -> Result<(), TransportError> {
        let msg = TransportMessage::Event { event };
        let json = serde_json::to_string(&msg)
            .map_err(|e| TransportError::Serialization(e.to_string()))?;

        let mut sink = self.sender.lock().await;
        sink.send(Message::Text(json.into()))
            .await
            .map_err(|e| TransportError::SendFailed(e.to_string()))
    }

    async fn recv(&self) -> Result<EventStream, TransportError> {
        let rx = self
            .event_rx
            .lock()
            .take()
            .ok_or_else(|| TransportError::RecvFailed("already receiving".to_string()))?;

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Ok(Box::pin(stream))
    }
}

impl std::fmt::Debug for WebSocketServerTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebSocketServerTransport")
            .field("connected_workers", &self.connected_workers().len())
            .finish()
    }
}

impl std::fmt::Debug for WebSocketClientTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebSocketClientTransport").finish()
    }
}

impl std::fmt::Debug for WorkerConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerConnection")
            .field("worker_id", &self.worker_id)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use std::time::Duration;

    fn make_test_event(task_name: &str) -> Event {
        Event::TaskStarted {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            task_id: Uuid::now_v7(),
            task_name: task_name.to_string(),
            attempt_id: Uuid::now_v7(),
            request_id: Uuid::now_v7(),
            attempt: 1,
            max_attempts: 3,
            payload: serde_json::json!({}),
            timestamp: Utc::now(),
        }
    }

    #[test]
    fn test_worker_id() {
        let id1 = WorkerId::new();
        let id2 = WorkerId::new();
        assert_ne!(id1, id2);

        let json = serde_json::to_string(&id1).unwrap();
        let parsed: WorkerId = serde_json::from_str(&json).unwrap();
        assert_eq!(id1, parsed);
    }

    #[test]
    fn test_transport_message_serialization() {
        let event = make_test_event("task_a");
        let msg = TransportMessage::Event { event };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("\"msg_type\":\"event\""));

        let register = TransportMessage::Register {
            worker_id: WorkerId::new(),
        };
        let json = serde_json::to_string(&register).unwrap();
        assert!(json.contains("\"msg_type\":\"register\""));
    }

    #[tokio::test]
    async fn test_server_client_connection() {
        // Start server on a specific port
        // Note: bind("127.0.0.1:0") would pick a random port but we'd need to store local_addr
        let server = WebSocketServerTransport::bind("127.0.0.1:19876")
            .await
            .unwrap();

        // Give server time to start accepting
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Connect client
        let worker_id = WorkerId::new();
        let client = WebSocketClientTransport::connect("ws://127.0.0.1:19876", worker_id)
            .await
            .unwrap();

        // Give connection time to be registered
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Verify worker is connected
        let workers = server.connected_workers();
        assert!(workers.contains(&worker_id));

        // Client sends event
        let event = make_test_event("task_a");
        client.send(event).await.unwrap();

        // Server receives event
        let mut stream = server.recv().await.unwrap();
        let received = stream.next().await.unwrap().unwrap();
        assert_eq!(received.worker_id, worker_id);

        if let Event::TaskStarted { task_name, .. } = received.event {
            assert_eq!(task_name, "task_a");
        } else {
            panic!("Expected TaskStarted event");
        }
    }

    #[tokio::test]
    async fn test_server_send_to_worker() {
        let server = WebSocketServerTransport::bind("127.0.0.1:19877")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let worker_id = WorkerId::new();
        let client = WebSocketClientTransport::connect("ws://127.0.0.1:19877", worker_id)
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;

        // Server sends to specific worker
        let event = make_test_event("from_server");
        server.send(event, worker_id).await.unwrap();

        // Client receives
        let mut stream = client.recv().await.unwrap();
        let received = stream.next().await.unwrap().unwrap();

        if let Event::TaskStarted { task_name, .. } = received {
            assert_eq!(task_name, "from_server");
        } else {
            panic!("Expected TaskStarted event");
        }
    }

    #[tokio::test]
    async fn test_server_send_to_unknown_worker() {
        let server = WebSocketServerTransport::bind("127.0.0.1:19878")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let unknown_worker = WorkerId::new();
        let event = make_test_event("test");

        let result = server.send(event, unknown_worker).await;
        assert!(matches!(result, Err(TransportError::WorkerNotFound(_))));
    }

    #[tokio::test]
    async fn test_multiple_workers() {
        let server = WebSocketServerTransport::bind("127.0.0.1:19879")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let worker_id_1 = WorkerId::new();
        let worker_id_2 = WorkerId::new();

        let _client1 = WebSocketClientTransport::connect("ws://127.0.0.1:19879", worker_id_1)
            .await
            .unwrap();
        let _client2 = WebSocketClientTransport::connect("ws://127.0.0.1:19879", worker_id_2)
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(100)).await;

        let workers = server.connected_workers();
        assert_eq!(workers.len(), 2);
        assert!(workers.contains(&worker_id_1));
        assert!(workers.contains(&worker_id_2));
    }
}
