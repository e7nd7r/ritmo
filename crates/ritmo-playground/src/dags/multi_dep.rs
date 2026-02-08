//! Multi-Dependency DAG
//!
//! Three independent root tasks feed into a single join task that merges
//! all three outputs. Tests multi-dependency extraction with 3+ upstream deps.
//!
//! ```text
//! fetch_price ──────┐
//! fetch_discount ───┤→ calculate_total
//! fetch_tax ────────┘
//! ```

use pergamini_orchestrator::{dag, task, Input, TaskContext, TaskOutput, TaskResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::sleep;

#[dag(name = "multi_dep", version = "1.0")]
#[derive(Debug, Clone, Default, Serialize, Deserialize, fake::Dummy)]
pub struct MultiDepDag {}

// ============================================================================
// Typed output structs
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize, TaskOutput)]
pub struct PriceData {
    pub base_price: f64,
    pub currency: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, TaskOutput)]
pub struct DiscountData {
    pub discount_percent: f64,
    pub code: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, TaskOutput)]
pub struct TaxData {
    pub tax_rate: f64,
    pub jurisdiction: String,
}

// ============================================================================
// fetch_price — independent root task
// ============================================================================

#[task(dag = MultiDepDag, idempotent = true)]
async fn fetch_price(_ctx: TaskContext<MultiDepDag>) -> TaskResult<Value> {
    eprintln!("[fetch_price] Looking up base price");
    sleep(Duration::from_millis(200)).await;

    let price = PriceData {
        base_price: 99.99,
        currency: "USD".into(),
    };
    eprintln!("[fetch_price] Done — ${:.2}", price.base_price);

    Ok(serde_json::to_value(price).expect("PriceData is serializable"))
}

// ============================================================================
// fetch_discount — independent root task
// ============================================================================

#[task(dag = MultiDepDag, idempotent = true)]
async fn fetch_discount(_ctx: TaskContext<MultiDepDag>) -> TaskResult<Value> {
    eprintln!("[fetch_discount] Looking up active discount");
    sleep(Duration::from_millis(150)).await;

    let discount = DiscountData {
        discount_percent: 15.0,
        code: "SAVE15".into(),
    };
    eprintln!("[fetch_discount] Done — {}%", discount.discount_percent);

    Ok(serde_json::to_value(discount).expect("DiscountData is serializable"))
}

// ============================================================================
// fetch_tax — independent root task
// ============================================================================

#[task(dag = MultiDepDag, idempotent = true)]
async fn fetch_tax(_ctx: TaskContext<MultiDepDag>) -> TaskResult<Value> {
    eprintln!("[fetch_tax] Looking up tax rate");
    sleep(Duration::from_millis(180)).await;

    let tax = TaxData {
        tax_rate: 8.25,
        jurisdiction: "CA".into(),
    };
    eprintln!("[fetch_tax] Done — {}%", tax.tax_rate);

    Ok(serde_json::to_value(tax).expect("TaxData is serializable"))
}

// ============================================================================
// calculate_total — joins all three upstream outputs
// ============================================================================

#[derive(Debug, Deserialize)]
struct CalculateInput {
    fetch_price: PriceData,
    fetch_discount: DiscountData,
    fetch_tax: TaxData,
}

#[task(dag = MultiDepDag, depends_on = [fetch_price, fetch_discount, fetch_tax], idempotent = true)]
async fn calculate_total(
    _ctx: TaskContext<MultiDepDag>,
    Input(input): Input<CalculateInput>,
) -> TaskResult<Value> {
    let price = &input.fetch_price;
    let discount = &input.fetch_discount;
    let tax = &input.fetch_tax;

    eprintln!(
        "[calculate_total] base=${:.2} discount={}% tax={}%",
        price.base_price, discount.discount_percent, tax.tax_rate,
    );
    sleep(Duration::from_millis(100)).await;

    let discounted = price.base_price * (1.0 - discount.discount_percent / 100.0);
    let total = discounted * (1.0 + tax.tax_rate / 100.0);

    eprintln!("[calculate_total] Done — total=${total:.2}");
    Ok(json!({
        "base_price": price.base_price,
        "currency": price.currency,
        "discount_percent": discount.discount_percent,
        "discount_code": discount.code,
        "tax_rate": tax.tax_rate,
        "jurisdiction": tax.jurisdiction,
        "discounted_price": discounted,
        "total": total,
    }))
}
