//! Output schema validation for task results.
//!
//! This module provides types and validation logic for ensuring task outputs
//! conform to declared schemas. This is used during DAG resume to verify
//! that completed task results are compatible with the current DAG version.
//!
//! # DSL Syntax
//!
//! The `#[task]` macro supports a concise DSL for declaring output schemas:
//!
//! ```ignore
//! #[task(
//!     dag = ProvisionDagV1,
//!     output_schema = {
//!         db_url: string,
//!         port: number,
//!         enabled: boolean,
//!         tags: [string],
//!         metadata: {
//!             created_by: string,
//!             version: number,
//!         },
//!         config?: object,
//!     }
//! )]
//! ```
//!
//! # Supported Types
//!
//! | DSL Syntax | SchemaType | Example Value |
//! |------------|------------|---------------|
//! | `string` | `String` | `"hello"` |
//! | `number` | `Number` | `42`, `3.14` |
//! | `boolean` | `Boolean` | `true`, `false` |
//! | `null` | `Null` | `null` |
//! | `[T]` | `Array(T)` | `["a", "b"]` |
//! | `{ ... }` | `Object(...)` | `{"key": "value"}` |
//! | `object` | `AnyObject` | `{"any": "shape"}` |
//! | `array` | `AnyArray` | `[1, "mixed", true]` |
//! | `field?` | optional | field can be missing or null |

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Supported schema types for task output validation.
///
/// Uses `BTreeMap` for `Object` variant to ensure deterministic serialization
/// order, which is important for snapshot testing.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub enum SchemaType {
    /// JSON string
    String,
    /// JSON number (integer or float)
    Number,
    /// JSON boolean
    Boolean,
    /// JSON null
    Null,
    /// Typed array: `[T]` where T is another SchemaType
    Array(Box<SchemaType>),
    /// Typed object with named fields (sorted by key for deterministic serialization)
    Object(BTreeMap<String, SchemaField>),
    /// Any JSON object (untyped)
    #[default]
    AnyObject,
    /// Any JSON array (untyped)
    AnyArray,
}

/// A field in an object schema.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SchemaField {
    /// The type of this field
    pub schema_type: SchemaType,
    /// Whether this field is optional (can be missing or null)
    pub optional: bool,
}

impl SchemaField {
    /// Create a required field with the given type.
    pub fn required(schema_type: SchemaType) -> Self {
        Self {
            schema_type,
            optional: false,
        }
    }

    /// Create an optional field with the given type.
    pub fn optional(schema_type: SchemaType) -> Self {
        Self {
            schema_type,
            optional: true,
        }
    }
}

/// Task output schema for validation.
///
/// Used to validate that task results conform to the expected structure
/// when resuming a DAG with a newer minor version.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct OutputSchema {
    /// Root schema (typically an Object with fields)
    pub root: SchemaType,
}

impl OutputSchema {
    /// Create a new schema with the given root type.
    pub fn new(root: SchemaType) -> Self {
        Self { root }
    }

    /// Create an object schema from a list of fields.
    pub fn object(fields: impl IntoIterator<Item = (impl Into<String>, SchemaField)>) -> Self {
        Self {
            root: SchemaType::Object(fields.into_iter().map(|(k, v)| (k.into(), v)).collect()),
        }
    }

    /// Validate a JSON value against this schema.
    pub fn validate(&self, value: &serde_json::Value) -> Result<(), SchemaError> {
        validate_type(&self.root, value, "$")
    }
}

/// Errors that can occur during schema validation.
#[derive(Debug, Clone, Error, PartialEq)]
pub enum SchemaError {
    /// Expected an object but got a different type.
    #[error("Expected object at {0}, got {1}")]
    NotAnObject(String, String),

    /// Expected an array but got a different type.
    #[error("Expected array at {0}, got {1}")]
    NotAnArray(String, String),

    /// A required field is missing.
    #[error("Missing required field: {0}")]
    MissingField(String),

    /// Type mismatch at a specific path.
    #[error("Type mismatch at {path}: expected {expected}, got {actual}")]
    TypeMismatch {
        path: String,
        expected: String,
        actual: String,
    },

    /// Unexpected null value for a non-optional field.
    #[error("Unexpected null at {0}")]
    UnexpectedNull(String),
}

/// Validate a JSON value against a schema type.
fn validate_type(
    schema: &SchemaType,
    value: &serde_json::Value,
    path: &str,
) -> Result<(), SchemaError> {
    match (schema, value) {
        // Primitives
        (SchemaType::String, serde_json::Value::String(_)) => Ok(()),
        (SchemaType::Number, serde_json::Value::Number(_)) => Ok(()),
        (SchemaType::Boolean, serde_json::Value::Bool(_)) => Ok(()),
        (SchemaType::Null, serde_json::Value::Null) => Ok(()),

        // Typed array
        (SchemaType::Array(inner), serde_json::Value::Array(arr)) => {
            for (i, item) in arr.iter().enumerate() {
                validate_type(inner, item, &format!("{path}[{i}]"))?;
            }
            Ok(())
        }

        // Typed object
        (SchemaType::Object(fields), serde_json::Value::Object(obj)) => {
            for (field_name, field_schema) in fields {
                let field_path = format!("{path}.{field_name}");
                match obj.get(field_name) {
                    Some(v) if v.is_null() && !field_schema.optional => {
                        return Err(SchemaError::UnexpectedNull(field_path));
                    }
                    Some(v) if !v.is_null() => {
                        validate_type(&field_schema.schema_type, v, &field_path)?;
                    }
                    Some(_) => {} // null and optional - ok
                    None if !field_schema.optional => {
                        return Err(SchemaError::MissingField(field_path));
                    }
                    None => {} // missing and optional - ok
                }
            }
            Ok(())
        }

        // Untyped containers
        (SchemaType::AnyObject, serde_json::Value::Object(_)) => Ok(()),
        (SchemaType::AnyArray, serde_json::Value::Array(_)) => Ok(()),

        // Type mismatches
        (schema, value) => Err(SchemaError::TypeMismatch {
            path: path.to_string(),
            expected: schema_type_name(schema),
            actual: json_type_name(value),
        }),
    }
}

/// Get the name of a schema type for error messages.
fn schema_type_name(t: &SchemaType) -> String {
    match t {
        SchemaType::String => "string".to_string(),
        SchemaType::Number => "number".to_string(),
        SchemaType::Boolean => "boolean".to_string(),
        SchemaType::Null => "null".to_string(),
        SchemaType::Array(inner) => format!("[{}]", schema_type_name(inner)),
        SchemaType::Object(_) => "object".to_string(),
        SchemaType::AnyObject => "object".to_string(),
        SchemaType::AnyArray => "array".to_string(),
    }
}

/// Get the name of a JSON value type for error messages.
fn json_type_name(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_validate_string() {
        let schema = OutputSchema::new(SchemaType::String);
        assert!(schema.validate(&json!("hello")).is_ok());
        assert!(schema.validate(&json!(123)).is_err());
    }

    #[test]
    fn test_validate_number() {
        let schema = OutputSchema::new(SchemaType::Number);
        assert!(schema.validate(&json!(42)).is_ok());
        assert!(schema.validate(&json!(3.15)).is_ok());
        assert!(schema.validate(&json!("hello")).is_err());
    }

    #[test]
    fn test_validate_boolean() {
        let schema = OutputSchema::new(SchemaType::Boolean);
        assert!(schema.validate(&json!(true)).is_ok());
        assert!(schema.validate(&json!(false)).is_ok());
        assert!(schema.validate(&json!("true")).is_err());
    }

    #[test]
    fn test_validate_null() {
        let schema = OutputSchema::new(SchemaType::Null);
        assert!(schema.validate(&json!(null)).is_ok());
        assert!(schema.validate(&json!("null")).is_err());
    }

    #[test]
    fn test_validate_typed_array() {
        let schema = OutputSchema::new(SchemaType::Array(Box::new(SchemaType::String)));
        assert!(schema.validate(&json!(["a", "b", "c"])).is_ok());
        assert!(schema.validate(&json!([])).is_ok());
        assert!(schema.validate(&json!([1, 2, 3])).is_err());
        assert!(schema.validate(&json!(["a", 1])).is_err());
    }

    #[test]
    fn test_validate_any_array() {
        let schema = OutputSchema::new(SchemaType::AnyArray);
        assert!(schema.validate(&json!(["a", 1, true, null])).is_ok());
        assert!(schema.validate(&json!([])).is_ok());
        assert!(schema.validate(&json!({"not": "array"})).is_err());
    }

    #[test]
    fn test_validate_any_object() {
        let schema = OutputSchema::new(SchemaType::AnyObject);
        assert!(schema
            .validate(&json!({"any": "shape", "num": 123}))
            .is_ok());
        assert!(schema.validate(&json!({})).is_ok());
        assert!(schema.validate(&json!(["not", "object"])).is_err());
    }

    #[test]
    fn test_validate_simple_object() {
        let schema = OutputSchema::object([
            ("name", SchemaField::required(SchemaType::String)),
            ("age", SchemaField::required(SchemaType::Number)),
        ]);

        assert!(schema
            .validate(&json!({"name": "Alice", "age": 30}))
            .is_ok());
        assert!(schema
            .validate(&json!({"name": "Alice", "age": 30, "extra": true}))
            .is_ok());

        // Missing required field
        let result = schema.validate(&json!({"name": "Alice"}));
        assert!(matches!(result, Err(SchemaError::MissingField(_))));

        // Wrong type
        let result = schema.validate(&json!({"name": "Alice", "age": "thirty"}));
        assert!(matches!(result, Err(SchemaError::TypeMismatch { .. })));
    }

    #[test]
    fn test_validate_optional_field() {
        let schema = OutputSchema::object([
            ("required", SchemaField::required(SchemaType::String)),
            ("optional", SchemaField::optional(SchemaType::Number)),
        ]);

        // Both present
        assert!(schema
            .validate(&json!({"required": "value", "optional": 42}))
            .is_ok());

        // Optional missing
        assert!(schema.validate(&json!({"required": "value"})).is_ok());

        // Optional null
        assert!(schema
            .validate(&json!({"required": "value", "optional": null}))
            .is_ok());

        // Required missing
        let result = schema.validate(&json!({"optional": 42}));
        assert!(matches!(result, Err(SchemaError::MissingField(_))));

        // Required null
        let result = schema.validate(&json!({"required": null, "optional": 42}));
        assert!(matches!(result, Err(SchemaError::UnexpectedNull(_))));
    }

    #[test]
    fn test_validate_nested_object() {
        let mut metadata_fields = BTreeMap::new();
        metadata_fields.insert(
            "created_by".to_string(),
            SchemaField::required(SchemaType::String),
        );
        metadata_fields.insert(
            "version".to_string(),
            SchemaField::required(SchemaType::Number),
        );

        let schema = OutputSchema::object([
            ("name", SchemaField::required(SchemaType::String)),
            (
                "metadata",
                SchemaField::required(SchemaType::Object(metadata_fields)),
            ),
        ]);

        assert!(schema
            .validate(&json!({
                "name": "test",
                "metadata": {
                    "created_by": "system",
                    "version": 1
                }
            }))
            .is_ok());

        // Missing nested field
        let result = schema.validate(&json!({
            "name": "test",
            "metadata": {
                "created_by": "system"
            }
        }));
        assert!(
            matches!(result, Err(SchemaError::MissingField(path)) if path == "$.metadata.version")
        );
    }

    #[test]
    fn test_validate_array_of_objects() {
        let mut item_fields = BTreeMap::new();
        item_fields.insert(
            "host".to_string(),
            SchemaField::required(SchemaType::String),
        );
        item_fields.insert(
            "port".to_string(),
            SchemaField::required(SchemaType::Number),
        );

        let schema =
            OutputSchema::new(SchemaType::Array(Box::new(SchemaType::Object(item_fields))));

        assert!(schema
            .validate(&json!([
                {"host": "localhost", "port": 5432},
                {"host": "replica", "port": 5433}
            ]))
            .is_ok());

        // Missing field in array item
        let result = schema.validate(&json!([
            {"host": "localhost", "port": 5432},
            {"host": "replica"}
        ]));
        assert!(matches!(result, Err(SchemaError::MissingField(path)) if path == "$[1].port"));
    }

    #[test]
    fn test_validate_complex_schema() {
        let mut metadata_fields = BTreeMap::new();
        metadata_fields.insert(
            "created_by".to_string(),
            SchemaField::required(SchemaType::String),
        );

        let schema = OutputSchema::object([
            ("db_url", SchemaField::required(SchemaType::String)),
            ("port", SchemaField::required(SchemaType::Number)),
            ("enabled", SchemaField::required(SchemaType::Boolean)),
            (
                "tags",
                SchemaField::required(SchemaType::Array(Box::new(SchemaType::String))),
            ),
            (
                "metadata",
                SchemaField::required(SchemaType::Object(metadata_fields)),
            ),
            ("config", SchemaField::optional(SchemaType::AnyObject)),
        ]);

        let valid = json!({
            "db_url": "postgres://localhost/db",
            "port": 5432,
            "enabled": true,
            "tags": ["production", "primary"],
            "metadata": {
                "created_by": "system"
            }
        });
        assert!(schema.validate(&valid).is_ok());

        let with_optional = json!({
            "db_url": "postgres://localhost/db",
            "port": 5432,
            "enabled": true,
            "tags": ["production"],
            "metadata": {
                "created_by": "admin"
            },
            "config": {
                "pool_size": 10
            }
        });
        assert!(schema.validate(&with_optional).is_ok());
    }

    #[test]
    fn test_error_messages() {
        let schema = OutputSchema::object([
            ("name", SchemaField::required(SchemaType::String)),
            ("count", SchemaField::required(SchemaType::Number)),
        ]);

        let result = schema.validate(&json!({"name": 123, "count": 1}));
        match result {
            Err(SchemaError::TypeMismatch {
                path,
                expected,
                actual,
            }) => {
                assert_eq!(path, "$.name");
                assert_eq!(expected, "string");
                assert_eq!(actual, "number");
            }
            _ => panic!("Expected TypeMismatch error"),
        }
    }

    #[test]
    fn test_schema_serialization() {
        let schema = OutputSchema::object([
            ("name", SchemaField::required(SchemaType::String)),
            (
                "items",
                SchemaField::optional(SchemaType::Array(Box::new(SchemaType::Number))),
            ),
        ]);

        let json = serde_json::to_string(&schema).unwrap();
        let parsed: OutputSchema = serde_json::from_str(&json).unwrap();
        assert_eq!(schema, parsed);
    }
}
