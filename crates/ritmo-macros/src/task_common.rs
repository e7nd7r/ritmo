//! Common utilities shared between task and rollback_task macros.

use proc_macro2::TokenStream;
use quote::quote;
use syn::{FnArg, GenericArgument, Ident, ItemFn, LitInt, LitStr, Pat, Path, PathArguments, Type};

// ============================================================================
// Parameter Parsing Types
// ============================================================================

/// The kind of task being parsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskKind {
    /// A forward task (`#[task]`).
    Task,
    /// A rollback task (`#[rollback_task]`).
    RollbackTask,
}

impl std::fmt::Display for TaskKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TaskKind::Task => write!(f, "task"),
            TaskKind::RollbackTask => write!(f, "rollback task"),
        }
    }
}

/// Parsed function parameters for task signatures.
#[derive(Debug)]
pub struct ParsedTaskParams {
    /// The DAG type extracted from TaskContext<D>.
    pub dag_type: Path,
    /// Input extractors (Input<T> parameters).
    pub input_extractors: Vec<ExtractorParam>,
    /// Dep extractors (Dep<T> parameters) - requires worker state.
    pub dep_extractors: Vec<ExtractorParam>,
}

/// A parsed extractor parameter.
#[derive(Debug)]
pub struct ExtractorParam {
    /// The binding pattern (e.g., `input` from `Input(input)`).
    pub binding: Ident,
    /// The inner type (e.g., `MyInput` from `Input<MyInput>`).
    pub inner_type: Type,
}

// ============================================================================
// Parameter Parsing Functions
// ============================================================================

/// Parse task function signature for extractors.
///
/// Expected format:
/// ```ignore
/// async fn my_task(
///     ctx: TaskContext<MyDag>,
///     Input(input): Input<MyInput>,
///     Dep(db): Dep<DbPool>,
/// ) -> TaskResult<MyOutput>
/// ```
pub fn parse_task_params(input: &ItemFn, task_kind: TaskKind) -> syn::Result<ParsedTaskParams> {
    let mut params_iter = input.sig.inputs.iter();

    // First parameter must be TaskContext<D>
    let first_param = params_iter.next().ok_or_else(|| {
        syn::Error::new_spanned(
            &input.sig,
            format!(
                "{} function must have at least one parameter: TaskContext<D>",
                task_kind
            ),
        )
    })?;

    let dag_type = extract_dag_type_from_task_context(first_param)?;

    // Parse remaining parameters as extractors
    let mut input_extractors = Vec::new();
    let mut dep_extractors = Vec::new();

    for param in params_iter {
        if let FnArg::Typed(pat_type) = param {
            // Check the type to determine extractor kind
            if let Type::Path(type_path) = pat_type.ty.as_ref() {
                if let Some(segment) = type_path.path.segments.last() {
                    let type_name = segment.ident.to_string();

                    match type_name.as_str() {
                        "Input" => {
                            let extractor = parse_extractor_param(pat_type, "Input")?;
                            input_extractors.push(extractor);
                        }
                        "Dep" => {
                            let extractor = parse_extractor_param(pat_type, "Dep")?;
                            dep_extractors.push(extractor);
                        }
                        _ => {
                            return Err(syn::Error::new_spanned(
                                param,
                                format!(
                                    "unknown extractor type `{}`. Expected `Input<T>` or `Dep<T>`",
                                    type_name
                                ),
                            ));
                        }
                    }
                }
            }
        }
    }

    Ok(ParsedTaskParams {
        dag_type,
        input_extractors,
        dep_extractors,
    })
}

/// Extract the DAG type from a TaskContext<D> parameter.
fn extract_dag_type_from_task_context(param: &FnArg) -> syn::Result<Path> {
    let FnArg::Typed(pat_type) = param else {
        return Err(syn::Error::new_spanned(
            param,
            "expected typed parameter, not self",
        ));
    };

    let Type::Path(type_path) = pat_type.ty.as_ref() else {
        return Err(syn::Error::new_spanned(
            &pat_type.ty,
            "expected TaskContext<D> type",
        ));
    };

    let segment =
        type_path.path.segments.last().ok_or_else(|| {
            syn::Error::new_spanned(&type_path.path, "expected TaskContext<D> type")
        })?;

    if segment.ident != "TaskContext" {
        return Err(syn::Error::new_spanned(
            segment,
            format!(
                "first parameter must be TaskContext<D>, found `{}`",
                segment.ident
            ),
        ));
    }

    // Extract the generic argument D
    let PathArguments::AngleBracketed(args) = &segment.arguments else {
        return Err(syn::Error::new_spanned(
            segment,
            "TaskContext must have a type parameter: TaskContext<MyDag>",
        ));
    };

    let GenericArgument::Type(Type::Path(dag_type_path)) = args.args.first().ok_or_else(|| {
        syn::Error::new_spanned(
            args,
            "TaskContext must have a type parameter: TaskContext<MyDag>",
        )
    })?
    else {
        return Err(syn::Error::new_spanned(
            args,
            "TaskContext type parameter must be a path",
        ));
    };

    Ok(dag_type_path.path.clone())
}

/// Parse an extractor parameter like `Input(input): Input<MyInput>`.
fn parse_extractor_param(
    pat_type: &syn::PatType,
    extractor_name: &str,
) -> syn::Result<ExtractorParam> {
    // Extract the binding from the pattern (e.g., `input` from `Input(input)`)
    let binding = match pat_type.pat.as_ref() {
        Pat::TupleStruct(tuple_struct) => {
            // Pattern like `Input(input)`
            if tuple_struct.elems.len() != 1 {
                return Err(syn::Error::new_spanned(
                    &tuple_struct.elems,
                    format!("{} extractor must have exactly one binding", extractor_name),
                ));
            }
            match tuple_struct.elems.first().unwrap() {
                Pat::Ident(pat_ident) => pat_ident.ident.clone(),
                other => {
                    return Err(syn::Error::new_spanned(
                        other,
                        format!("{} binding must be an identifier", extractor_name),
                    ));
                }
            }
        }
        Pat::Ident(pat_ident) => {
            // Simple pattern like just `input: Input<MyInput>` (without destructuring)
            pat_ident.ident.clone()
        }
        other => {
            return Err(syn::Error::new_spanned(
                other,
                format!(
                    "expected {}(binding) pattern or simple identifier",
                    extractor_name
                ),
            ));
        }
    };

    // Extract the inner type from Input<T> or Dep<T>
    let Type::Path(type_path) = pat_type.ty.as_ref() else {
        return Err(syn::Error::new_spanned(
            &pat_type.ty,
            format!("expected {}<T> type", extractor_name),
        ));
    };

    let segment = type_path.path.segments.last().ok_or_else(|| {
        syn::Error::new_spanned(
            &type_path.path,
            format!("expected {}<T> type", extractor_name),
        )
    })?;

    let PathArguments::AngleBracketed(args) = &segment.arguments else {
        return Err(syn::Error::new_spanned(
            segment,
            format!(
                "{} must have a type parameter: {}<T>",
                extractor_name, extractor_name
            ),
        ));
    };

    let GenericArgument::Type(inner_type) = args.args.first().ok_or_else(|| {
        syn::Error::new_spanned(
            args,
            format!(
                "{} must have a type parameter: {}<T>",
                extractor_name, extractor_name
            ),
        )
    })?
    else {
        return Err(syn::Error::new_spanned(
            args,
            format!("{} type parameter must be a type", extractor_name),
        ));
    };

    Ok(ExtractorParam {
        binding,
        inner_type: inner_type.clone(),
    })
}

// ============================================================================
// Code Generation Functions
// ============================================================================

/// Generate a task factory closure.
///
/// This function generates the factory code for both `#[task]` and `#[rollback_task]`
/// macros, handling:
/// - Parameter parsing from function signature
/// - DAG type downcasting
/// - `Dep<T>` extraction from worker state
/// - `Input<T>` extraction from task context
/// - Function invocation with proper argument ordering
pub fn generate_task_factory(
    input: &ItemFn,
    task_name: &str,
    task_kind: TaskKind,
) -> syn::Result<TokenStream> {
    let params = parse_task_params(input, task_kind)?;
    let fn_name = &input.sig.ident;
    let dag_type = &params.dag_type;
    let task_kind_str = task_kind.to_string();

    // Generate Dep<T> extractions
    let dep_extractions: Vec<TokenStream> = params
        .dep_extractors
        .iter()
        .map(|extractor| {
            let binding = &extractor.binding;
            let inner_type = &extractor.inner_type;
            quote! {
                let #binding = {
                    type __StateType = <#dag_type as pergamini_orchestrator::HasWorkerState>::State;
                    let __state_any = __exec_ctx.worker_state
                        .as_ref()
                        .expect(concat!(
                            #task_kind_str, " '", #task_name, "' uses Dep<", stringify!(#inner_type),
                            "> but worker has no state. Create worker with Worker::with_state()."
                        ));
                    let __state = __state_any
                        .downcast_ref::<__StateType>()
                        .expect(concat!(
                            "Worker state type mismatch for ", #task_kind_str, " '", #task_name,
                            "'. Expected ", stringify!(__StateType)
                        ));
                    <pergamini_orchestrator::Dep<#inner_type>
                        as pergamini_orchestrator::FromDeps<__StateType>>::from_deps(__state)
                        .await
                        .map_err(|e| -> pergamini_orchestrator::TaskError { e.into() })?
                        .into_inner()
                };
            }
        })
        .collect();

    // Generate Input<T> extractions
    let input_extractions: Vec<TokenStream> = params
        .input_extractors
        .iter()
        .map(|extractor| {
            let binding = &extractor.binding;
            let inner_type = &extractor.inner_type;
            quote! {
                let #binding = {
                    let __extracted = <pergamini_orchestrator::Input<#inner_type>
                        as pergamini_orchestrator::FromTaskContext<#dag_type>>::from_context(&__ctx)?;
                    __extracted.into_inner()
                };
            }
        })
        .collect();

    // Build function call arguments: ctx, then Dep<T>s, then Input<T>s
    let fn_args: Vec<TokenStream> = std::iter::once(quote! { __ctx })
        .chain(params.dep_extractors.iter().map(|e| {
            let binding = &e.binding;
            let inner_type = &e.inner_type;
            quote! { pergamini_orchestrator::Dep::<#inner_type>(#binding) }
        }))
        .chain(params.input_extractors.iter().map(|e| {
            let binding = &e.binding;
            let inner_type = &e.inner_type;
            quote! { pergamini_orchestrator::Input::<#inner_type>(#binding) }
        }))
        .collect();

    Ok(quote! {
        |__exec_ctx: pergamini_orchestrator::ExecutionContext,
         __dag_any: std::sync::Arc<dyn std::any::Any + Send + Sync>|
            -> futures::future::BoxFuture<'static, pergamini_orchestrator::TaskResult<serde_json::Value>> {
            Box::pin(async move {
                let __dag = __dag_any
                    .downcast::<#dag_type>()
                    .expect(concat!("Invalid DAG context type for ", #task_kind_str, " ", #task_name));

                #(#dep_extractions)*

                let __ctx = pergamini_orchestrator::TaskContext::new(
                    __exec_ctx.execution_id,
                    __exec_ctx.dag_name,
                    __exec_ctx.dag_version,
                    __exec_ctx.task_name,
                    __exec_ctx.attempt,
                    __exec_ctx.max_attempts,
                    __dag,
                    __exec_ctx.events,
                    __exec_ctx.input,
                )
                .with_cancellation_token(__exec_ctx.cancellation_token);

                #(#input_extractions)*

                let __result = #fn_name(#(#fn_args),*).await?;

                Ok(serde_json::to_value(__result)
                    .expect(concat!("Failed to serialize output for ", #task_kind_str, " ", #task_name)))
            })
        }
    })
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_task_params_with_dep() {
        let input: ItemFn = syn::parse_quote! {
            async fn my_task(
                ctx: TaskContext<MyDag>,
                Dep(db): Dep<DbPool>,
            ) -> TaskResult<()> {}
        };

        let params = parse_task_params(&input, TaskKind::Task).unwrap();
        assert_eq!(params.dag_type.segments.last().unwrap().ident, "MyDag");
        assert_eq!(params.dep_extractors.len(), 1);
        assert_eq!(params.dep_extractors[0].binding.to_string(), "db");
        assert!(params.input_extractors.is_empty());
    }

    #[test]
    fn test_parse_task_params_with_multiple_deps() {
        let input: ItemFn = syn::parse_quote! {
            async fn my_task(
                ctx: TaskContext<MyDag>,
                Dep(db): Dep<DbPool>,
                Dep(cloud): Dep<CloudProvider>,
            ) -> TaskResult<()> {}
        };

        let params = parse_task_params(&input, TaskKind::Task).unwrap();
        assert_eq!(params.dep_extractors.len(), 2);
        assert_eq!(params.dep_extractors[0].binding.to_string(), "db");
        assert_eq!(params.dep_extractors[1].binding.to_string(), "cloud");
    }

    #[test]
    fn test_parse_task_params_with_mixed_extractors() {
        let input: ItemFn = syn::parse_quote! {
            async fn my_task(
                ctx: TaskContext<MyDag>,
                Dep(db): Dep<DbPool>,
                Input(config): Input<TaskConfig>,
                Dep(cloud): Dep<CloudProvider>,
            ) -> TaskResult<()> {}
        };

        let params = parse_task_params(&input, TaskKind::Task).unwrap();

        // Deps should be in order
        assert_eq!(params.dep_extractors.len(), 2);
        assert_eq!(params.dep_extractors[0].binding.to_string(), "db");
        assert_eq!(params.dep_extractors[1].binding.to_string(), "cloud");

        // Inputs should be in order
        assert_eq!(params.input_extractors.len(), 1);
        assert_eq!(params.input_extractors[0].binding.to_string(), "config");
    }

    #[test]
    fn test_parse_task_params_dep_without_destructure() {
        // Dep<T> can also be used without destructuring pattern
        let input: ItemFn = syn::parse_quote! {
            async fn my_task(
                ctx: TaskContext<MyDag>,
                db: Dep<DbPool>,
            ) -> TaskResult<()> {}
        };

        let params = parse_task_params(&input, TaskKind::Task).unwrap();
        assert_eq!(params.dep_extractors.len(), 1);
        assert_eq!(params.dep_extractors[0].binding.to_string(), "db");
    }

    #[test]
    fn test_parse_task_params_error_message_uses_task_kind() {
        // Verify that error messages include the task kind
        let input: ItemFn = syn::parse_quote! {
            async fn my_task() -> TaskResult<()> {}
        };

        let task_err = parse_task_params(&input, TaskKind::Task).unwrap_err();
        assert!(task_err.to_string().contains("task"));

        let rollback_err = parse_task_params(&input, TaskKind::RollbackTask).unwrap_err();
        assert!(rollback_err.to_string().contains("rollback task"));
    }
}
