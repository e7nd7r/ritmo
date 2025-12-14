//! Worker module for task execution.
//!
//! The Worker is responsible for executing individual tasks assigned by the Executor.
//! It implements a state machine that handles:
//!
//! - Task resolution from the registry
//! - Sending lifecycle events (TaskStarted, TaskCompleted, TaskFailed)
//! - Waiting for acknowledgments from the Scheduler
//! - Retry logic for event delivery
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────────┐
//! │                         Worker                                  │
//! │  ┌─────────────────────────────────────────────────────────┐    │
//! │  │                   State Machine                         │    │
//! │  │                                                         │    │
//! │  │  Idle ──► Resolving ──► SendingStarted ──► AwaitingAck  │    │
//! │  │                              │                    │     │    │
//! │  │                              ▼                    ▼     │    │
//! │  │                         Executing ──► SendingResult     │    │
//! │  │                                              │          │    │
//! │  │                                              ▼          │    │
//! │  │                                        AwaitingAck      │    │
//! │  │                                              │          │    │
//! │  │                                              ▼          │    │
//! │  │                                           Done ◄────────┤    │
//! │  │                                              │          │    │
//! │  │                              ┌───────────────┴────────┐ │    │
//! │  │                              ▼                        ▼ │    │
//! │  │                        Idle (Continuous)    Terminated  │    │
//! │  │                                            (OneShot)    │    │
//! │  └─────────────────────────────────────────────────────────┘    │
//! │                              │                                  │
//! │                              ▼                                  │
//! │                    ┌───────────────────┐                        │
//! │                    │    Transport      │                        │
//! │                    │  (send events,    │                        │
//! │                    │   receive acks)   │                        │
//! │                    └───────────────────┘                        │
//! └─────────────────────────────────────────────────────────────────┘
//! ```
//!
//! # Key Design Points
//!
//! - **Worker does NOT retry task execution** - only event delivery
//! - **Scheduler handles task retries** (with rollback if configured)
//! - **All events flow through the same transport** (no separate ack channels)
//! - **Mode-based termination**: `Continuous` loops back to Idle, `OneShot` terminates

mod execution;
pub mod state;

pub use execution::{Worker, WorkerError};
pub use state::{WorkerConfig, WorkerMode, WorkerState, WorkerStateError, WorkerTaskContext};
