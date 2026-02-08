//! Rollback Flow DAG
//!
//! Demonstrates `#[rollback_task]` for compensating actions on failure.
//! When `send_confirmation` fails, the rollback task `refund_payment`
//! automatically executes to reverse the payment.
//!
//! ```text
//!   charge_payment ──→ send_confirmation
//!       │
//!   [rollback: refund_payment]
//! ```
//!
//! To test the rollback flow:
//! ```bash
//! # Run — send_confirmation will fail, triggering refund_payment rollback
//! playground run rollback_flow
//!
//! # Set env var to make send_confirmation succeed
//! CONFIRM_SUCCEED=1 playground run rollback_flow
//! ```

use pergamini_orchestrator::{
    dag, rollback_task, task, Input, TaskContext, TaskError, TaskOutput, TaskResult,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::sleep;

#[dag(name = "rollback_flow", version = "1.0")]
#[derive(Debug, Clone, Default, Serialize, Deserialize, fake::Dummy)]
pub struct RollbackFlowDag {}

// ============================================================================
// Typed output structs
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize, TaskOutput)]
pub struct PaymentResult {
    pub transaction_id: String,
    pub amount: f64,
    pub status: String,
}

// ============================================================================
// refund_payment — rollback task for charge_payment
//
// NOTE: Rollback tasks must be defined BEFORE the forward task that
// references them via the `rollback = ...` attribute.
// ============================================================================

#[rollback_task(dag = RollbackFlowDag)]
async fn refund_payment(_ctx: TaskContext<RollbackFlowDag>) -> TaskResult<Value> {
    eprintln!("[refund_payment] ROLLBACK — issuing refund");
    sleep(Duration::from_millis(300)).await;

    eprintln!("[refund_payment] Done — refund issued");
    Ok(json!({
        "refunded": true,
        "status": "refund_completed",
    }))
}

// ============================================================================
// charge_payment — processes payment (with rollback on failure)
// ============================================================================

#[task(dag = RollbackFlowDag, rollback = refund_payment)]
async fn charge_payment(_ctx: TaskContext<RollbackFlowDag>) -> TaskResult<Value> {
    eprintln!("[charge_payment] Processing payment of $99.99");
    sleep(Duration::from_millis(400)).await;

    let payment = PaymentResult {
        transaction_id: "TXN-ROLLBACK-001".into(),
        amount: 99.99,
        status: "captured".into(),
    };

    eprintln!(
        "[charge_payment] Done — txn={} amount=${:.2}",
        payment.transaction_id, payment.amount,
    );
    Ok(serde_json::to_value(payment).expect("PaymentResult is serializable"))
}

// ============================================================================
// send_confirmation — may fail, causing rollback of charge_payment
// ============================================================================

#[derive(Debug, Deserialize)]
struct ConfirmInput {
    charge_payment: PaymentResult,
}

#[task(dag = RollbackFlowDag, depends_on = [charge_payment], idempotent = true)]
async fn send_confirmation(
    _ctx: TaskContext<RollbackFlowDag>,
    Input(input): Input<ConfirmInput>,
) -> TaskResult<Value> {
    let payment = &input.charge_payment;

    eprintln!(
        "[send_confirmation] Sending confirmation for txn={}",
        payment.transaction_id,
    );
    sleep(Duration::from_millis(200)).await;

    // Controlled failure: fail unless CONFIRM_SUCCEED env var is set
    if std::env::var("CONFIRM_SUCCEED").is_err() {
        eprintln!("[send_confirmation] FAILING — set CONFIRM_SUCCEED=1 to succeed");
        return Err(TaskError::fatal(
            "Simulated failure: email service unavailable",
        ));
    }

    eprintln!("[send_confirmation] Done — email sent");
    Ok(json!({
        "confirmed": true,
        "transaction_id": payment.transaction_id,
        "amount": payment.amount,
    }))
}
