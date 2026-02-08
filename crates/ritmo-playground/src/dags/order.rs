//! Order Workflow DAG (Trigger-Activated)
//!
//! A multi-step order processing pipeline triggered by an `order.created` event.
//! Demonstrates trigger→DAG matching and payload propagation.
//!
//! ```text
//! validate_order → reserve_inventory → charge_payment → send_confirmation
//! ```
//!
//! The DAG is registered with a trigger so it can be activated via:
//! ```bash
//! playground trigger order.created --payload '{"order_id": "ORD-123", ...}'
//! ```
//!
//! NOTE: The trigger command is not yet implemented in the playground CLI.
//! This DAG can still be run directly: `playground run order_workflow`

use pergamini_orchestrator::{dag, task, Input, TaskContext, TaskError, TaskOutput, TaskResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::sleep;

#[dag(name = "order_workflow", version = "1.0")]
#[derive(Debug, Clone, Default, Serialize, Deserialize, fake::Dummy)]
pub struct OrderWorkflowDag {}

// ============================================================================
// Typed output structs
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize, TaskOutput)]
pub struct ValidationResult {
    pub order_id: String,
    pub is_valid: bool,
    pub total: f64,
    pub item_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, TaskOutput)]
pub struct InventoryReservation {
    pub reservation_id: String,
    pub order_id: String,
    pub reserved_items: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, TaskOutput)]
pub struct PaymentResult {
    pub transaction_id: String,
    pub order_id: String,
    pub amount: f64,
    pub status: String,
}

// ============================================================================
// validate_order — validates the incoming order
// ============================================================================

#[task(dag = OrderWorkflowDag, idempotent = true)]
async fn validate_order(_ctx: TaskContext<OrderWorkflowDag>) -> TaskResult<Value> {
    eprintln!("[validate_order] Validating order");
    sleep(Duration::from_millis(200)).await;

    // Simulate order validation
    let result = ValidationResult {
        order_id: "ORD-12345".into(),
        is_valid: true,
        total: 149.99,
        item_count: 3,
    };

    eprintln!(
        "[validate_order] Done — order={} valid={} total=${:.2}",
        result.order_id, result.is_valid, result.total,
    );
    Ok(serde_json::to_value(result).expect("ValidationResult is serializable"))
}

// ============================================================================
// reserve_inventory — reserves items in inventory
// ============================================================================

#[derive(Debug, Deserialize)]
struct ReserveInput {
    validate_order: ValidationResult,
}

#[task(dag = OrderWorkflowDag, depends_on = [validate_order], idempotent = true)]
async fn reserve_inventory(
    _ctx: TaskContext<OrderWorkflowDag>,
    Input(input): Input<ReserveInput>,
) -> TaskResult<Value> {
    let validation = &input.validate_order;

    if !validation.is_valid {
        return Err(TaskError::fatal("Order validation failed"));
    }

    eprintln!(
        "[reserve_inventory] Reserving {} items for order {}",
        validation.item_count, validation.order_id,
    );
    sleep(Duration::from_millis(300)).await;

    let reservation = InventoryReservation {
        reservation_id: "RSV-98765".into(),
        order_id: validation.order_id.clone(),
        reserved_items: validation.item_count,
    };

    eprintln!(
        "[reserve_inventory] Done — reservation={}",
        reservation.reservation_id,
    );
    Ok(serde_json::to_value(reservation).expect("InventoryReservation is serializable"))
}

// ============================================================================
// charge_payment — processes payment
// ============================================================================

#[derive(Debug, Deserialize)]
struct ChargeInput {
    validate_order: ValidationResult,
    reserve_inventory: InventoryReservation,
}

#[task(dag = OrderWorkflowDag, depends_on = [validate_order, reserve_inventory], idempotent = true)]
async fn charge_payment(
    _ctx: TaskContext<OrderWorkflowDag>,
    Input(input): Input<ChargeInput>,
) -> TaskResult<Value> {
    let order = &input.validate_order;
    let reservation = &input.reserve_inventory;

    eprintln!(
        "[charge_payment] Charging ${:.2} for order {} (reservation={})",
        order.total, order.order_id, reservation.reservation_id,
    );
    sleep(Duration::from_millis(400)).await;

    let payment = PaymentResult {
        transaction_id: "TXN-55555".into(),
        order_id: order.order_id.clone(),
        amount: order.total,
        status: "captured".into(),
    };

    eprintln!(
        "[charge_payment] Done — txn={} status={}",
        payment.transaction_id, payment.status,
    );
    Ok(serde_json::to_value(payment).expect("PaymentResult is serializable"))
}

// ============================================================================
// send_confirmation — sends order confirmation
// ============================================================================

#[derive(Debug, Deserialize)]
struct ConfirmationInput {
    validate_order: ValidationResult,
    charge_payment: PaymentResult,
}

#[task(dag = OrderWorkflowDag, depends_on = [validate_order, charge_payment], idempotent = true)]
async fn send_confirmation(
    _ctx: TaskContext<OrderWorkflowDag>,
    Input(input): Input<ConfirmationInput>,
) -> TaskResult<Value> {
    let order = &input.validate_order;
    let payment = &input.charge_payment;

    eprintln!(
        "[send_confirmation] Sending confirmation for order {} (txn={})",
        order.order_id, payment.transaction_id,
    );
    sleep(Duration::from_millis(150)).await;

    eprintln!("[send_confirmation] Done — email sent");
    Ok(json!({
        "order_id": order.order_id,
        "transaction_id": payment.transaction_id,
        "amount": payment.amount,
        "items": order.item_count,
        "email_sent": true,
        "status": "confirmed",
    }))
}
