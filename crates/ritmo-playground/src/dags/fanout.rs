//! Wide Fanout DAG
//!
//! A fan-out / fan-in topology with 10 parallel workers:
//!
//! ```text
//!             source
//!       /  /  / | \  \  \
//!      w1 w2 w3 ... w8 w9 w10    (10 parallel workers)
//!       \  \  \ | /  /  /
//!             sink
//! ```
//!
//! Tests concurrency limits, parallel task handling, and fan-in join with
//! many upstream dependencies.

use pergamini_orchestrator::{dag, task, Input, TaskContext, TaskResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::sleep;

#[dag(name = "wide_fanout", version = "1.0")]
#[derive(Debug, Clone, Default, Serialize, Deserialize, fake::Dummy)]
pub struct WideFanoutDag {}

// ============================================================================
// source — root task, produces work items
// ============================================================================

#[task(dag = WideFanoutDag, idempotent = true)]
async fn source(_ctx: TaskContext<WideFanoutDag>) -> TaskResult<Value> {
    eprintln!("[source] Producing work items for 10 workers");
    sleep(Duration::from_millis(100)).await;

    Ok(json!({
        "batch_id": "batch-001",
        "total_items": 100,
    }))
}

// ============================================================================
// workers 1–10 — parallel processing
// ============================================================================

// Helper: each worker receives the source output and processes a slice.
// We use a macro to avoid repeating the same boilerplate 10 times.

macro_rules! define_worker {
    ($fn_name:ident, $input_ty:ident, $index:expr) => {
        #[derive(Debug, Deserialize)]
        struct $input_ty {
            source: SourceOutput,
        }

        #[task(dag = WideFanoutDag, depends_on = [source], idempotent = true)]
        async fn $fn_name(
            _ctx: TaskContext<WideFanoutDag>,
            Input(input): Input<$input_ty>,
        ) -> TaskResult<Value> {
            let worker_id = $index;
            let items_per_worker = input.source.total_items / 10;
            let start = (worker_id - 1) * items_per_worker;
            let end = start + items_per_worker;

            eprintln!(
                "[worker_{worker_id}] Processing items {start}..{end} from {}",
                input.source.batch_id,
            );
            // Simulate variable processing time
            sleep(Duration::from_millis(200 + (worker_id as u64 * 30))).await;
            eprintln!("[worker_{worker_id}] Done — processed {items_per_worker} items");

            Ok(json!({
                "worker_id": worker_id,
                "processed": items_per_worker,
                "range": [start, end],
            }))
        }
    };
}

#[derive(Debug, Deserialize, Clone)]
struct SourceOutput {
    batch_id: String,
    total_items: usize,
}

define_worker!(worker_1, Worker1Input, 1);
define_worker!(worker_2, Worker2Input, 2);
define_worker!(worker_3, Worker3Input, 3);
define_worker!(worker_4, Worker4Input, 4);
define_worker!(worker_5, Worker5Input, 5);
define_worker!(worker_6, Worker6Input, 6);
define_worker!(worker_7, Worker7Input, 7);
define_worker!(worker_8, Worker8Input, 8);
define_worker!(worker_9, Worker9Input, 9);
define_worker!(worker_10, Worker10Input, 10);

// ============================================================================
// sink — fan-in: collects results from all 10 workers
// ============================================================================

#[derive(Debug, Deserialize)]
struct SinkInput {
    worker_1: WorkerOutput,
    worker_2: WorkerOutput,
    worker_3: WorkerOutput,
    worker_4: WorkerOutput,
    worker_5: WorkerOutput,
    worker_6: WorkerOutput,
    worker_7: WorkerOutput,
    worker_8: WorkerOutput,
    worker_9: WorkerOutput,
    worker_10: WorkerOutput,
}

#[derive(Debug, Deserialize)]
struct WorkerOutput {
    processed: usize,
}

#[task(
    dag = WideFanoutDag,
    depends_on = [worker_1, worker_2, worker_3, worker_4, worker_5,
                  worker_6, worker_7, worker_8, worker_9, worker_10],
    idempotent = true
)]
async fn sink(
    _ctx: TaskContext<WideFanoutDag>,
    Input(input): Input<SinkInput>,
) -> TaskResult<Value> {
    let workers = [
        &input.worker_1,
        &input.worker_2,
        &input.worker_3,
        &input.worker_4,
        &input.worker_5,
        &input.worker_6,
        &input.worker_7,
        &input.worker_8,
        &input.worker_9,
        &input.worker_10,
    ];

    let total_processed: usize = workers.iter().map(|w| w.processed).sum();
    eprintln!("[sink] Collecting results from {} workers", workers.len());
    sleep(Duration::from_millis(100)).await;

    eprintln!("[sink] Done — total_processed={total_processed}");
    Ok(json!({
        "workers_completed": workers.len(),
        "total_processed": total_processed,
        "status": "aggregated",
    }))
}
