//! Trigger handling methods for the Scheduler.
//!
//! This module contains methods for handling incoming trigger events from
//! the dispatcher and scheduling the triggered DAGs.

use super::Scheduler;
use crate::dispatcher::{TriggerEvent, TriggerReceiver};
use crate::executor::Executor;
use crate::registry::{find_trigger_registration_for_dag, get_global_registry};
use crate::storage::StorageBackend;
use crate::TriggerContext;

impl<B, E, R> Scheduler<B, E, R>
where
    B: StorageBackend,
    E: Executor,
    R: TriggerReceiver,
{
    // ========================================================================
    // Trigger Handling Methods
    // ========================================================================

    /// Handle an incoming trigger event from the dispatcher.
    ///
    /// This method:
    /// 1. Validates the trigger is registered for the specified DAG
    /// 2. Executes the trigger to transform input → output
    /// 3. Builds the DAG with the trigger output
    /// 4. Schedules the DAG for execution
    /// 5. Sends acknowledgment back to the dispatcher
    ///
    /// # Arguments
    ///
    /// * `event` - The trigger event from the dispatcher
    ///
    /// # Example
    ///
    /// ```ignore
    /// // In scheduler event loop
    /// while let Some(event) = trigger_rx.recv().await {
    ///     scheduler.handle_trigger_event(event).await;
    /// }
    /// ```
    pub async fn handle_trigger_event(&self, event: TriggerEvent) {
        // 1. Find the trigger registration
        let registration =
            match find_trigger_registration_for_dag(&event.dag_name, &event.trigger_name) {
                Some(reg) => reg,
                None => {
                    let _ = event.response_tx.send(Err(format!(
                        "trigger '{}' not registered for DAG '{}'",
                        event.trigger_name, event.dag_name
                    )));
                    return;
                }
            };

        // 2. Create trigger context
        let registry = get_global_registry();
        let dag_def = match registry.get_latest(&event.dag_name) {
            Some(def) => def,
            None => {
                let _ = event.response_tx.send(Err(format!(
                    "DAG '{}' not found in registry",
                    event.dag_name
                )));
                return;
            }
        };

        let ctx = TriggerContext::new(
            event.execution_id.as_uuid(),
            &event.dag_name,
            dag_def.version.to_string(),
        );

        // 3. Execute the trigger to get output
        let trigger_output = match (registration.execute)(event.input.clone(), ctx).await {
            Ok(output) => output,
            Err(e) => {
                let _ = event
                    .response_tx
                    .send(Err(format!("trigger execution failed: {}", e)));
                return;
            }
        };

        // 4. Build the DAG with trigger output
        let dag = match dag_def.builder.build(&trigger_output) {
            Ok(dag) => dag,
            Err(e) => {
                let _ = event
                    .response_tx
                    .send(Err(format!("failed to build DAG: {}", e)));
                return;
            }
        };

        // 5. Schedule the DAG with the execution_id and trigger output as payload
        // The payload is stored so tick() can rebuild the DAG from the registry
        match self
            .schedule_with_id(&dag, event.execution_id, trigger_output)
            .await
        {
            Ok(_execution_id) => {
                // Success - send acknowledgment
                let _ = event.response_tx.send(Ok(()));
            }
            Err(e) => {
                let _ = event
                    .response_tx
                    .send(Err(format!("failed to schedule DAG: {}", e)));
            }
        }
    }
}
