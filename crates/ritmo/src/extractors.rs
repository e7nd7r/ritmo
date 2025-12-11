//! Extractors for task input data.
//!
//! Extractors provide a type-safe way to access input data from dependency outputs.

use serde::de::DeserializeOwned;
use thiserror::Error;

use crate::TaskContext;

/// Error type for input extraction failures.
#[derive(Debug, Error)]
pub enum InputError {
    /// Failed to deserialize input JSON into the expected type.
    #[error("failed to deserialize input: {0}")]
    Deserialization(#[from] serde_json::Error),
}

/// Trait for extracting data from task context.
///
/// Types implementing this trait can be used as parameters in task functions
/// to extract typed data from the task's input.
pub trait FromTaskContext<D>: Sized {
    /// The error type returned when extraction fails.
    type Rejection: Into<crate::TaskError>;

    /// Extract the value from the task context.
    fn from_context(ctx: &TaskContext<D>) -> Result<Self, Self::Rejection>;
}

/// Extractor for typed task input.
///
/// `Input<T>` deserializes the merged output from dependency tasks into type `T`.
/// The input JSON structure follows the namespaced output convention where each
/// dependency's output is keyed by task name.
///
/// # Example
///
/// ```ignore
/// #[derive(Deserialize)]
/// struct MigrationInput {
///     create_database: DbOutput,  // Output from "create_database" task
/// }
///
/// #[task(dag = MyDag, depends_on = [create_database])]
/// async fn run_migrations(
///     ctx: TaskContext<MyDag>,
///     Input(input): Input<MigrationInput>,
/// ) -> TaskResult<MigrationOutput> {
///     let db_url = &input.create_database.db_url;
///     // ...
/// }
/// ```
#[derive(Debug, Clone)]
pub struct Input<T>(pub T);

impl<T> Input<T> {
    /// Unwrap the inner value.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T: DeserializeOwned, D> FromTaskContext<D> for Input<T> {
    type Rejection = InputError;

    fn from_context(ctx: &TaskContext<D>) -> Result<Self, Self::Rejection> {
        let value: T = serde_json::from_value(ctx.input_raw().clone())?;
        Ok(Input(value))
    }
}

// Convert InputError to TaskError
impl From<InputError> for crate::TaskError {
    fn from(err: InputError) -> Self {
        crate::TaskError::fatal(err.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EventSender;
    use serde::Deserialize;
    use serde_json::json;
    use std::sync::Arc;
    use tokio::sync::mpsc;
    use uuid::Uuid;

    #[derive(Debug, Clone)]
    struct TestDag;

    fn create_test_context(input: serde_json::Value) -> TaskContext<TestDag> {
        let (tx, _rx) = mpsc::channel(10);
        let events = EventSender::new(
            Uuid::now_v7(),
            "test_dag",
            Uuid::now_v7(),
            "test_task",
            json!({}),
            tx,
        );

        TaskContext::new(
            Uuid::now_v7(),
            "test_dag",
            "1.0",
            "test_task",
            1,
            3,
            Arc::new(TestDag),
            events,
            input,
        )
    }

    #[test]
    fn test_input_extraction_success() {
        #[derive(Debug, Deserialize, PartialEq)]
        struct DbOutput {
            db_url: String,
            port: u32,
        }

        #[derive(Debug, Deserialize)]
        struct TaskInput {
            create_database: DbOutput,
        }

        let ctx = create_test_context(json!({
            "create_database": {
                "db_url": "postgres://localhost",
                "port": 5432
            }
        }));

        let Input(input) = Input::<TaskInput>::from_context(&ctx).unwrap();
        assert_eq!(input.create_database.db_url, "postgres://localhost");
        assert_eq!(input.create_database.port, 5432);
    }

    #[test]
    fn test_input_extraction_missing_field() {
        #[allow(dead_code)]
        #[derive(Debug, Deserialize)]
        struct TaskInput {
            create_database: String,
        }

        let ctx = create_test_context(json!({
            "other_task": "value"
        }));

        let result = Input::<TaskInput>::from_context(&ctx);
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert!(err.to_string().contains("missing field"));
    }

    #[test]
    fn test_input_extraction_wrong_type() {
        #[allow(dead_code)]
        #[derive(Debug, Deserialize)]
        struct TaskInput {
            value: u32,
        }

        let ctx = create_test_context(json!({
            "value": "not a number"
        }));

        let result = Input::<TaskInput>::from_context(&ctx);
        assert!(result.is_err());
    }

    #[test]
    fn test_input_into_inner() {
        let input = Input("hello".to_string());
        assert_eq!(input.into_inner(), "hello");
    }

    #[test]
    fn test_input_error_display() {
        let json_err = serde_json::from_str::<String>("not valid json").unwrap_err();
        let err = InputError::Deserialization(json_err);
        assert!(err.to_string().contains("failed to deserialize"));
    }

    #[test]
    fn test_input_error_to_task_error() {
        let json_err = serde_json::from_str::<String>("123").unwrap_err();
        let input_err = InputError::Deserialization(json_err);
        let task_err: crate::TaskError = input_err.into();
        assert!(!task_err.is_retryable());
    }
}
