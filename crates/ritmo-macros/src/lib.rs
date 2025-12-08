//! Proc macros for pergamini-orchestrator DAG definitions.
//!
//! This crate provides the `#[dag]` attribute macro for defining DAG structs.

use proc_macro::TokenStream;
use proc_macro_error2::proc_macro_error;
use syn::{parse_macro_input, DeriveInput};

mod dag;

/// Define a DAG struct with metadata and auto-generated `into_dag()` method.
///
/// # Attributes
///
/// - `name` - Required. The name of the DAG (e.g., "provision").
/// - `version` - Required. Semantic version for recovery compatibility (e.g., "1.0").
/// - `retry` - Optional. Maximum retry attempts for the DAG (default: 1).
/// - `idempotent` - Optional. Whether the DAG is idempotent (default: false).
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::dag;
///
/// #[dag(name = "provision", version = "1.0", retry = 2)]
/// pub struct ProvisionDag {
///     pub tenant_id: Uuid,
///     pub neon: NeonClient,
/// }
/// ```
///
/// # Generated Code
///
/// The macro generates:
///
/// ```ignore
/// impl ProvisionDag {
///     pub const DAG_NAME: &'static str = "provision";
///     pub const DAG_VERSION: &'static str = "1.0";
///     pub const MAX_RETRY: u32 = 2;
///     pub const IS_IDEMPOTENT: bool = false;
///
///     pub fn into_dag(self) -> pergamini_orchestrator::Dag { ... }
/// }
/// ```
#[proc_macro_attribute]
#[proc_macro_error]
pub fn dag(attr: TokenStream, item: TokenStream) -> TokenStream {
    let args = parse_macro_input!(attr as dag::DagArgs);
    let input = parse_macro_input!(item as DeriveInput);

    dag::expand_dag(args, input)
        .unwrap_or_else(|e| e.to_compile_error())
        .into()
}
