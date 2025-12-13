#![cfg(feature = "integration")]
//! Test 4.1-4.4: Payload Tests
//!
//! Validates the #[payload] attribute for defining task initial payloads.

use pergamini_orchestrator::{dag, task, EventSender, TaskResult};
use serde_json::json;

// =============================================================================
// Test 4.1: Context Field Access
// =============================================================================

mod context_field {
    use super::*;

    #[dag(name = "ctx_field_dag", version = "1.0", auto_register = false)]
    pub struct CtxFieldDag {
        pub tenant_id: String,
    }

    #[task(dag = CtxFieldDag, idempotent = true)]
    #[payload(tenant_id = ctx.tenant_id)]
    pub async fn task_with_ctx(
        _ctx: &CtxFieldDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "done"}))
    }

    #[test]
    fn test_payload_contains_ctx_field() {
        let dag = CtxFieldDag {
            tenant_id: "tenant-123".into(),
        }
        .into_dag();

        let task = dag
            .tasks
            .values()
            .find(|t| t.name == "task_with_ctx")
            .unwrap();

        assert_eq!(
            task.payload,
            json!({"tenant_id": "tenant-123"}),
            "Payload should contain ctx.tenant_id value"
        );
    }
}

// =============================================================================
// Test 4.2: Nested Field Access
// =============================================================================

mod nested_field {
    use super::*;

    pub struct Config {
        pub database_name: String,
    }

    #[dag(name = "nested_field_dag", version = "1.0", auto_register = false)]
    pub struct NestedFieldDag {
        pub config: Config,
    }

    #[task(dag = NestedFieldDag, idempotent = true)]
    #[payload(db_name = ctx.config.database_name)]
    pub async fn task_with_nested(
        _ctx: &NestedFieldDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "done"}))
    }

    #[test]
    fn test_payload_contains_nested_field() {
        let dag = NestedFieldDag {
            config: Config {
                database_name: "my_database".into(),
            },
        }
        .into_dag();

        let task = dag
            .tasks
            .values()
            .find(|t| t.name == "task_with_nested")
            .unwrap();

        assert_eq!(
            task.payload,
            json!({"db_name": "my_database"}),
            "Payload should contain nested field value"
        );
    }
}

// =============================================================================
// Test 4.3: Mixed Payload (Context + Literals)
// =============================================================================

mod mixed_payload {
    use super::*;

    #[dag(name = "mixed_payload_dag", version = "1.0", auto_register = false)]
    pub struct MixedPayloadDag {
        pub tenant_id: String,
    }

    #[task(dag = MixedPayloadDag, idempotent = true)]
    #[payload(tenant_id = ctx.tenant_id, resource_type = "database", priority = 5, enabled = true)]
    pub async fn task_with_mixed(
        _ctx: &MixedPayloadDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "done"}))
    }

    #[test]
    fn test_payload_contains_mixed_values() {
        let dag = MixedPayloadDag {
            tenant_id: "tenant-456".into(),
        }
        .into_dag();

        let task = dag
            .tasks
            .values()
            .find(|t| t.name == "task_with_mixed")
            .unwrap();

        assert_eq!(task.payload["tenant_id"], "tenant-456");
        assert_eq!(task.payload["resource_type"], "database");
        assert_eq!(task.payload["priority"], 5);
        assert_eq!(task.payload["enabled"], true);
    }
}

// =============================================================================
// Test 4.4: Empty Payload (Default)
// =============================================================================

mod empty_payload {
    use super::*;

    #[dag(name = "empty_payload_dag", version = "1.0", auto_register = false)]
    pub struct EmptyPayloadDag {
        #[allow(dead_code)]
        pub value: String,
    }

    #[task(dag = EmptyPayloadDag, idempotent = true)]
    pub async fn task_no_payload(
        _ctx: &EmptyPayloadDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "done"}))
    }

    #[test]
    fn test_default_empty_payload() {
        let dag = EmptyPayloadDag {
            value: "test".into(),
        }
        .into_dag();

        let task = dag
            .tasks
            .values()
            .find(|t| t.name == "task_no_payload")
            .unwrap();

        assert_eq!(
            task.payload,
            json!({}),
            "Task without #[payload] should have empty JSON object"
        );
    }
}
