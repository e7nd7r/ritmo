//! Data Processing DAG
//!
//! A fan-out / fan-in pipeline that exercises parallel execution:
//!
//! ```text
//!        fetch_data
//!        /        \
//!   transform   validate     (parallel branches)
//!        \        /
//!        aggregate            (fan-in — joins both)
//!            |
//!         publish             (final step)
//! ```

use pergamini_orchestrator::{dag, task, Input, TaskContext, TaskResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::sleep;

/// Data processing DAG with parallel branches and a fan-in join.
#[dag(name = "data_processing", version = "1.0")]
#[derive(Debug, Clone, Default, Serialize, Deserialize, fake::Dummy)]
pub struct DataProcessingDag {}

// ============================================================================
// fetch_data — root task, produces raw records
// ============================================================================

#[task(dag = DataProcessingDag, idempotent = true)]
async fn fetch_data(_ctx: TaskContext<DataProcessingDag>) -> TaskResult<Value> {
    eprintln!("[fetch_data] Starting — fetching raw records");
    sleep(Duration::from_millis(300)).await;

    let records = vec![
        json!({"id": 1, "name": "Alice", "score": 85}),
        json!({"id": 2, "name": "Bob",   "score": 92}),
        json!({"id": 3, "name": "Carol", "score": 78}),
    ];
    eprintln!("[fetch_data] Done — fetched {} records", records.len());

    Ok(json!({ "records": records, "count": records.len() }))
}

// ============================================================================
// transform — parallel branch A: normalise scores to 0..1
// ============================================================================

#[derive(Debug, Deserialize)]
struct TransformInput {
    fetch_data: FetchOutput,
}

#[derive(Debug, Deserialize)]
struct FetchOutput {
    records: Vec<Record>,
    count: usize,
}

#[derive(Debug, Clone, Deserialize)]
struct Record {
    id: u32,
    name: String,
    score: f64,
}

#[task(dag = DataProcessingDag, depends_on = [fetch_data], idempotent = true)]
async fn transform(
    _ctx: TaskContext<DataProcessingDag>,
    Input(input): Input<TransformInput>,
) -> TaskResult<Value> {
    eprintln!(
        "[transform] Starting — normalising {} records",
        input.fetch_data.count
    );
    sleep(Duration::from_millis(400)).await;

    let normalised: Vec<Value> = input
        .fetch_data
        .records
        .iter()
        .map(|r| {
            json!({
                "id": r.id,
                "name": r.name,
                "normalised_score": r.score / 100.0,
            })
        })
        .collect();

    eprintln!(
        "[transform] Done — produced {} normalised records",
        normalised.len()
    );
    Ok(json!({ "normalised": normalised }))
}

// ============================================================================
// validate — parallel branch B: check data quality
// ============================================================================

#[derive(Debug, Deserialize)]
struct ValidateInput {
    fetch_data: ValidateFetchOutput,
}

#[derive(Debug, Deserialize)]
struct ValidateFetchOutput {
    records: Vec<ValidateRecord>,
}

#[derive(Debug, Deserialize)]
struct ValidateRecord {
    id: u32,
    name: String,
    score: f64,
}

#[task(dag = DataProcessingDag, depends_on = [fetch_data], idempotent = true)]
async fn validate(
    _ctx: TaskContext<DataProcessingDag>,
    Input(input): Input<ValidateInput>,
) -> TaskResult<Value> {
    eprintln!(
        "[validate] Starting — validating {} records",
        input.fetch_data.records.len()
    );
    sleep(Duration::from_millis(250)).await;

    let mut valid = 0u32;
    let mut invalid = 0u32;
    let mut issues: Vec<String> = Vec::new();

    for r in &input.fetch_data.records {
        if r.score < 0.0 || r.score > 100.0 {
            invalid += 1;
            issues.push(format!("Record {}: score {} out of range", r.id, r.score));
        } else if r.name.is_empty() {
            invalid += 1;
            issues.push(format!("Record {}: empty name", r.id));
        } else {
            valid += 1;
        }
    }

    eprintln!("[validate] Done — {valid} valid, {invalid} invalid");
    Ok(json!({
        "valid_count": valid,
        "invalid_count": invalid,
        "issues": issues,
        "passed": invalid == 0,
    }))
}

// ============================================================================
// aggregate — fan-in: merge results from both branches
// ============================================================================

#[derive(Debug, Deserialize)]
struct AggregateInput {
    transform: TransformOutput,
    validate: ValidateOutput,
}

#[derive(Debug, Deserialize)]
struct TransformOutput {
    normalised: Vec<NormalisedRecord>,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct NormalisedRecord {
    id: u32,
    name: String,
    normalised_score: f64,
}

#[derive(Debug, Deserialize)]
struct ValidateOutput {
    valid_count: u32,
    invalid_count: u32,
    passed: bool,
}

#[task(dag = DataProcessingDag, depends_on = [transform, validate], idempotent = true)]
async fn aggregate(
    _ctx: TaskContext<DataProcessingDag>,
    Input(input): Input<AggregateInput>,
) -> TaskResult<Value> {
    eprintln!(
        "[aggregate] Starting — merging {} normalised records (validation passed={})",
        input.transform.normalised.len(),
        input.validate.passed,
    );
    sleep(Duration::from_millis(200)).await;

    let avg_score: f64 = if input.transform.normalised.is_empty() {
        0.0
    } else {
        let sum: f64 = input
            .transform
            .normalised
            .iter()
            .map(|r| r.normalised_score)
            .sum();
        sum / input.transform.normalised.len() as f64
    };

    let top_performer = input
        .transform
        .normalised
        .iter()
        .max_by(|a, b| a.normalised_score.partial_cmp(&b.normalised_score).unwrap())
        .map(|r| r.name.clone())
        .unwrap_or_default();

    eprintln!("[aggregate] Done — avg_score={avg_score:.2}, top={top_performer}");
    Ok(json!({
        "record_count": input.transform.normalised.len(),
        "average_score": avg_score,
        "top_performer": top_performer,
        "validation_passed": input.validate.passed,
        "quality": {
            "valid": input.validate.valid_count,
            "invalid": input.validate.invalid_count,
        },
    }))
}

// ============================================================================
// publish — final step
// ============================================================================

#[derive(Debug, Deserialize)]
struct PublishInput {
    aggregate: AggregateOutput,
}

#[derive(Debug, Deserialize)]
struct AggregateOutput {
    record_count: usize,
    average_score: f64,
    top_performer: String,
    validation_passed: bool,
}

#[task(dag = DataProcessingDag, depends_on = [aggregate], idempotent = true)]
async fn publish(
    _ctx: TaskContext<DataProcessingDag>,
    Input(input): Input<PublishInput>,
) -> TaskResult<Value> {
    let agg = &input.aggregate;
    eprintln!(
        "[publish] Starting — publishing report ({} records, avg={:.2})",
        agg.record_count, agg.average_score,
    );
    sleep(Duration::from_millis(150)).await;

    eprintln!(
        "[publish] Done — report published (top performer: {})",
        agg.top_performer
    );
    Ok(json!({
        "status": "published",
        "summary": format!(
            "{} records processed, avg score {:.0}%, top performer: {}",
            agg.record_count,
            agg.average_score * 100.0,
            agg.top_performer,
        ),
        "validation_passed": agg.validation_passed,
    }))
}
