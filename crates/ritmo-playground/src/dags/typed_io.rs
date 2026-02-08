//! Typed I/O DAG
//!
//! Demonstrates `#[derive(TaskOutput)]` for typed outputs and `Input<T>` for
//! typed inputs. Validates the type system ergonomics and output schema
//! generation for DAG resume compatibility checks.
//!
//! ```text
//! fetch_user → enrich_user → send_notification
//! ```

use pergamini_orchestrator::{dag, task, Input, TaskContext, TaskOutput, TaskResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::sleep;

#[dag(name = "typed_io", version = "1.0")]
#[derive(Debug, Clone, Default, Serialize, Deserialize, fake::Dummy)]
pub struct TypedIoDag {}

// ============================================================================
// Typed output structs — derive TaskOutput for schema validation
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize, TaskOutput)]
pub struct UserData {
    pub user_id: String,
    pub email: String,
    pub score: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize, TaskOutput)]
pub struct EnrichedUser {
    pub user_id: String,
    pub email: String,
    pub score: i32,
    pub tier: String,
    pub discounts: Vec<String>,
}

// ============================================================================
// fetch_user — produces typed UserData
// ============================================================================

#[task(dag = TypedIoDag, idempotent = true)]
async fn fetch_user(_ctx: TaskContext<TypedIoDag>) -> TaskResult<Value> {
    eprintln!("[fetch_user] Looking up user profile");
    sleep(Duration::from_millis(200)).await;

    let user = UserData {
        user_id: "u-123".into(),
        email: "alice@example.com".into(),
        score: 85,
    };
    eprintln!(
        "[fetch_user] Done — user={}, score={}",
        user.user_id, user.score
    );

    // Serialize the typed output to Value
    Ok(serde_json::to_value(user).expect("UserData is serializable"))
}

// ============================================================================
// enrich_user — receives UserData, produces EnrichedUser
// ============================================================================

#[derive(Debug, Deserialize)]
struct EnrichInput {
    fetch_user: UserData,
}

#[task(dag = TypedIoDag, depends_on = [fetch_user], idempotent = true)]
async fn enrich_user(
    _ctx: TaskContext<TypedIoDag>,
    Input(input): Input<EnrichInput>,
) -> TaskResult<Value> {
    let user = &input.fetch_user;
    eprintln!(
        "[enrich_user] Enriching user={} (score={})",
        user.user_id, user.score
    );
    sleep(Duration::from_millis(250)).await;

    let tier = if user.score > 80 {
        "gold"
    } else if user.score > 50 {
        "silver"
    } else {
        "bronze"
    };

    let discounts = match tier {
        "gold" => vec!["GOLD20".to_string(), "FREESHIP".to_string()],
        "silver" => vec!["SILVER10".to_string()],
        _ => vec![],
    };

    let enriched = EnrichedUser {
        user_id: user.user_id.clone(),
        email: user.email.clone(),
        score: user.score,
        tier: tier.into(),
        discounts,
    };
    eprintln!(
        "[enrich_user] Done — tier={}, discounts={}",
        enriched.tier,
        enriched.discounts.len()
    );

    Ok(serde_json::to_value(enriched).expect("EnrichedUser is serializable"))
}

// ============================================================================
// send_notification — receives EnrichedUser, sends a notification
// ============================================================================

#[derive(Debug, Deserialize)]
struct NotificationInput {
    enrich_user: EnrichedUser,
}

#[task(dag = TypedIoDag, depends_on = [enrich_user], idempotent = true)]
async fn send_notification(
    _ctx: TaskContext<TypedIoDag>,
    Input(input): Input<NotificationInput>,
) -> TaskResult<Value> {
    let enriched = &input.enrich_user;
    eprintln!(
        "[send_notification] Sending to {} (tier={})",
        enriched.email, enriched.tier
    );
    sleep(Duration::from_millis(150)).await;

    eprintln!("[send_notification] Done — notification sent");
    Ok(json!({
        "sent_to": enriched.email,
        "tier": enriched.tier,
        "discounts_applied": enriched.discounts,
        "notification_type": "welcome",
    }))
}
