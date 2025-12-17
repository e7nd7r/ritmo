//! Common utilities shared between task and rollback_task macros.

use proc_macro2::TokenStream;
use quote::quote;
use syn::{LitInt, LitStr};

/// Generate retry config tokens from retry count and/or strategy.
///
/// Returns a function pointer that produces a `RetryConfig`.
pub fn generate_retry_config_tokens(
    retry: Option<&LitInt>,
    retry_strategy: Option<&LitStr>,
) -> syn::Result<TokenStream> {
    match (retry, retry_strategy) {
        (Some(retry_count), _) => {
            Ok(quote! { || pergamini_orchestrator::RetryConfig::with_max_attempts(#retry_count) })
        }
        (None, Some(strategy)) => {
            let strategy_str = strategy.value();
            match strategy_str.as_str() {
                "none" => Ok(quote! { || pergamini_orchestrator::RetryStrategy::None.to_config() }),
                "quick" => {
                    Ok(quote! { || pergamini_orchestrator::RetryStrategy::Quick.to_config() })
                }
                "patient" => {
                    Ok(quote! { || pergamini_orchestrator::RetryStrategy::Patient.to_config() })
                }
                "default" => {
                    Ok(quote! { || pergamini_orchestrator::RetryStrategy::Default.to_config() })
                }
                _ => Err(syn::Error::new_spanned(
                    strategy,
                    "unknown retry_strategy, expected: \"none\", \"quick\", \"patient\", or \"default\"",
                )),
            }
        }
        (None, None) => Ok(quote! { pergamini_orchestrator::RetryConfig::default }),
    }
}

/// Generate TaskContext creation code from ExecutionContext.
///
/// This is used by both `#[task]` and `#[rollback_task]` macros to create
/// a TaskContext with cancellation token from the ExecutionContext.
pub fn generate_task_context_creation(dag_type: &syn::Path, task_name: &str) -> TokenStream {
    quote! {
        let __dag = __dag_any
            .downcast::<#dag_type>()
            .expect(concat!("Invalid DAG context type for task ", #task_name));

        let __task_ctx = pergamini_orchestrator::TaskContext::new(
            __exec_ctx.execution_id,
            __exec_ctx.dag_name,
            __exec_ctx.dag_version,
            __exec_ctx.task_name,
            __exec_ctx.attempt,
            __exec_ctx.max_attempts,
            __dag,
            __exec_ctx.events,
            __exec_ctx.input,
        ).with_cancellation_token(__exec_ctx.cancellation_token);
    }
}
