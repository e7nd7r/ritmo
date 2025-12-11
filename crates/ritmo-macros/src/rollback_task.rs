//! Implementation of the `#[rollback_task]` macro.
//!
//! Rollback tasks are a special kind of task that:
//! - Are implicitly idempotent (safe to re-run)
//! - Only run during the rollback phase (not during forward execution)
//! - Are referenced by forward tasks via the `rollback` attribute

use proc_macro2::TokenStream;
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{Ident, ItemFn, LitInt, LitStr, Path, Token};

use crate::payload::extract_payload_attrs;
use crate::schema::Schema;

/// Parsed arguments for the `#[rollback_task]` macro.
#[derive(Debug)]
pub struct RollbackTaskArgs {
    /// The DAG type this task belongs to (required).
    pub dag: Option<Path>,
    /// Optional custom name (defaults to function name).
    pub name: Option<LitStr>,
    /// Override retry count.
    pub retry: Option<LitInt>,
    /// Retry strategy name: "none", "quick", "patient", "default".
    pub retry_strategy: Option<LitStr>,
    /// Output schema for validating task output on resume.
    pub output_schema: Option<Schema>,
}

impl Parse for RollbackTaskArgs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut dag = None;
        let mut name = None;
        let mut retry = None;
        let mut retry_strategy = None;
        let mut output_schema = None;

        let args = Punctuated::<RollbackTaskArg, Token![,]>::parse_terminated(input)?;

        for arg in args {
            match arg.key.to_string().as_str() {
                "dag" => {
                    if dag.is_some() {
                        return Err(syn::Error::new_spanned(arg.key, "duplicate `dag` argument"));
                    }
                    dag = Some(arg.value_path()?);
                }
                "name" => {
                    if name.is_some() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `name` argument",
                        ));
                    }
                    name = Some(arg.value_str()?);
                }
                "retry" => {
                    if retry.is_some() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `retry` argument",
                        ));
                    }
                    retry = Some(arg.value_int()?);
                }
                "retry_strategy" => {
                    if retry_strategy.is_some() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `retry_strategy` argument",
                        ));
                    }
                    retry_strategy = Some(arg.value_str()?);
                }
                "output_schema" => {
                    if output_schema.is_some() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `output_schema` argument",
                        ));
                    }
                    output_schema = Some(arg.value_schema()?);
                }
                "idempotent" => {
                    return Err(syn::Error::new_spanned(
                        arg.key,
                        "rollback tasks are implicitly idempotent; remove the `idempotent` attribute",
                    ));
                }
                "depends_on" => {
                    return Err(syn::Error::new_spanned(
                        arg.key,
                        "rollback tasks cannot have dependencies; they are triggered by forward task rollback",
                    ));
                }
                "rollback" => {
                    return Err(syn::Error::new_spanned(
                        arg.key,
                        "rollback tasks cannot have their own rollback; they are already rollback tasks",
                    ));
                }
                other => {
                    return Err(syn::Error::new_spanned(
                        arg.key,
                        format!("unknown argument `{}`", other),
                    ));
                }
            }
        }

        Ok(RollbackTaskArgs {
            dag,
            name,
            retry,
            retry_strategy,
            output_schema,
        })
    }
}

/// A single key = value argument.
struct RollbackTaskArg {
    key: Ident,
    value: RollbackTaskArgValue,
}

/// Possible values for rollback task arguments.
enum RollbackTaskArgValue {
    /// A path like `MyDag` or `crate::MyDag`.
    Path(Path),
    /// A string literal like `"task_name"`.
    Str(LitStr),
    /// An integer literal like `5`.
    Int(LitInt),
    /// A schema definition like `{ name: string, count: number }`.
    Schema(Schema),
    /// A boolean literal like `true` or `false` (used to detect invalid idempotent attr).
    #[allow(dead_code)]
    Bool(syn::LitBool),
    /// A list of identifiers like `[task_a, task_b]` (used to detect invalid depends_on attr).
    #[allow(dead_code)]
    IdentList(Vec<Ident>),
}

impl Parse for RollbackTaskArg {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let key: Ident = input.parse()?;
        let _: Token![=] = input.parse()?;

        // Try to parse the value based on what we see
        let value = if input.peek(syn::token::Brace) {
            // It's a schema: { field: type, ... }
            RollbackTaskArgValue::Schema(input.parse()?)
        } else if input.peek(LitStr) {
            RollbackTaskArgValue::Str(input.parse()?)
        } else if input.peek(LitInt) {
            RollbackTaskArgValue::Int(input.parse()?)
        } else if input.peek(syn::LitBool) {
            // Boolean literal (for idempotent detection)
            RollbackTaskArgValue::Bool(input.parse()?)
        } else if input.peek(syn::token::Bracket) {
            // Bracketed list of identifiers (for depends_on detection)
            let content;
            syn::bracketed!(content in input);
            let idents = content
                .parse_terminated(Ident::parse, Token![,])?
                .into_iter()
                .collect();
            RollbackTaskArgValue::IdentList(idents)
        } else {
            // Try path (covers both simple idents and complex paths)
            RollbackTaskArgValue::Path(input.parse()?)
        };

        Ok(RollbackTaskArg { key, value })
    }
}

impl RollbackTaskArg {
    fn value_path(&self) -> syn::Result<Path> {
        match &self.value {
            RollbackTaskArgValue::Path(p) => Ok(p.clone()),
            _ => Err(syn::Error::new_spanned(
                &self.key,
                "expected path (e.g., MyDag or crate::MyDag)",
            )),
        }
    }

    fn value_str(&self) -> syn::Result<LitStr> {
        match &self.value {
            RollbackTaskArgValue::Str(s) => Ok(s.clone()),
            _ => Err(syn::Error::new_spanned(
                &self.key,
                "expected string literal",
            )),
        }
    }

    fn value_int(&self) -> syn::Result<LitInt> {
        match &self.value {
            RollbackTaskArgValue::Int(i) => Ok(i.clone()),
            _ => Err(syn::Error::new_spanned(
                &self.key,
                "expected integer literal",
            )),
        }
    }

    fn value_schema(&self) -> syn::Result<Schema> {
        match &self.value {
            RollbackTaskArgValue::Schema(s) => Ok(s.clone()),
            _ => Err(syn::Error::new_spanned(
                &self.key,
                "expected schema definition (e.g., { name: string, count: number })",
            )),
        }
    }
}

/// Validate that a task function is async.
fn validate_async(input: &ItemFn) -> syn::Result<()> {
    if input.sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            input.sig.fn_token,
            "rollback task functions must be async",
        ));
    }
    Ok(())
}

/// Expand the `#[rollback_task]` macro.
pub fn expand_rollback_task(args: RollbackTaskArgs, input: ItemFn) -> syn::Result<TokenStream> {
    // Validate task function is async
    validate_async(&input)?;

    // Validate required arguments
    let dag_type = args.dag.ok_or_else(|| {
        syn::Error::new_spanned(
            &input.sig.ident,
            "missing required `dag` argument in #[rollback_task]",
        )
    })?;

    // Extract #[payload] attributes and get remaining attributes
    let (payload_fields, remaining_attrs) = extract_payload_attrs(&input.attrs)?;

    // Create a modified function with payload attributes removed
    let mut clean_fn = input.clone();
    clean_fn.attrs = remaining_attrs;

    // Get the function name
    let fn_name = &input.sig.ident;
    let fn_name_str = fn_name.to_string();

    // Determine the task name (custom or default to fn name)
    let task_name = args
        .name
        .map(|s| s.value())
        .unwrap_or_else(|| fn_name_str.clone());

    // Build retry config factory (function pointer to allow static context)
    let retry_config_tokens = match (&args.retry, &args.retry_strategy) {
        (Some(retry_count), _) => {
            quote! { || pergamini_orchestrator::RetryConfig::with_max_attempts(#retry_count) }
        }
        (None, Some(strategy)) => {
            let strategy_str = strategy.value();
            match strategy_str.as_str() {
                "none" => quote! { || pergamini_orchestrator::RetryStrategy::None.to_config() },
                "quick" => quote! { || pergamini_orchestrator::RetryStrategy::Quick.to_config() },
                "patient" => {
                    quote! { || pergamini_orchestrator::RetryStrategy::Patient.to_config() }
                }
                "default" => {
                    quote! { || pergamini_orchestrator::RetryStrategy::Default.to_config() }
                }
                _ => {
                    return Err(syn::Error::new_spanned(
                        strategy,
                        "unknown retry_strategy, expected: \"none\", \"quick\", \"patient\", or \"default\"",
                    ));
                }
            }
        }
        (None, None) => quote! { pergamini_orchestrator::RetryConfig::default },
    };

    // Generate payload factory
    let payload_factory_tokens = payload_fields.generate_payload_factory(&dag_type);

    // Generate output schema factory
    let output_schema_tokens = match &args.output_schema {
        Some(schema) => schema.generate_tokens(),
        None => quote! { || None },
    };

    // Generate the rollback struct name in PascalCase with __Rollback_ prefix
    // e.g., delete_database -> __Rollback_DeleteDatabase
    let rollback_struct_name = {
        let name_str = fn_name.to_string();
        let pascal_case: String = name_str
            .split('_')
            .map(|part| {
                let mut chars = part.chars();
                match chars.next() {
                    None => String::new(),
                    Some(first) => first.to_uppercase().chain(chars).collect(),
                }
            })
            .collect();
        syn::Ident::new(&format!("__Rollback_{}", pascal_case), fn_name.span())
    };

    // Generate the registration
    // Rollback tasks:
    // - Have no dependencies (depends_on = &[])
    // - Have no rollback task (rollback_task = None)
    // - Are implicitly idempotent (is_idempotent = true)
    // - Are rollback tasks (is_rollback = true)
    let expanded = quote! {
        #clean_fn

        /// Struct for compile-time rollback task validation.
        /// Used by #[task(rollback = ...)] to verify the target is a rollback task.
        #[doc(hidden)]
        #[allow(non_camel_case_types)]
        pub struct #rollback_struct_name;

        impl pergamini_orchestrator::RollbackTask for #rollback_struct_name {}

        ::inventory::submit! {
            pergamini_orchestrator::TaskRegistration {
                dag_type_id: std::any::TypeId::of::<#dag_type>(),
                task_name: #task_name,
                depends_on: &[],
                rollback_task: None,
                deprecated_in: None,
                is_idempotent: true,
                is_rollback: true,
                always_rerun: false,
                retry_config: #retry_config_tokens,
                factory: |ctx: std::sync::Arc<dyn std::any::Any + Send + Sync>,
                          events: pergamini_orchestrator::EventSender|
                         -> futures::future::BoxFuture<'static, pergamini_orchestrator::TaskResult<serde_json::Value>> {
                    Box::pin(async move {
                        let ctx = ctx
                            .downcast_ref::<#dag_type>()
                            .expect(concat!("Invalid DAG context type for rollback task ", #task_name));
                        #fn_name(ctx, events).await
                    })
                },
                payload_factory: #payload_factory_tokens,
                output_schema: #output_schema_tokens,
            }
        }
    };

    Ok(expanded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_rollback_task_args_minimal() {
        let tokens: TokenStream = quote! {
            dag = ProvisionDag
        };

        let args: RollbackTaskArgs = syn::parse2(tokens).unwrap();
        assert!(args.dag.is_some());
        assert!(args.name.is_none());
        assert!(args.retry.is_none());
        assert!(args.retry_strategy.is_none());
        assert!(args.output_schema.is_none());
    }

    #[test]
    fn test_parse_rollback_task_args_with_name() {
        let tokens: TokenStream = quote! {
            dag = MyDag, name = "custom_rollback"
        };

        let args: RollbackTaskArgs = syn::parse2(tokens).unwrap();
        assert!(args.dag.is_some());
        assert_eq!(args.name.unwrap().value(), "custom_rollback");
    }

    #[test]
    fn test_parse_rollback_task_args_with_retry() {
        let tokens: TokenStream = quote! {
            dag = MyDag, retry = 5
        };

        let args: RollbackTaskArgs = syn::parse2(tokens).unwrap();
        assert!(args.dag.is_some());
        assert_eq!(args.retry.unwrap().base10_parse::<u32>().unwrap(), 5);
    }

    #[test]
    fn test_parse_rollback_task_args_with_retry_strategy() {
        let tokens: TokenStream = quote! {
            dag = MyDag, retry_strategy = "patient"
        };

        let args: RollbackTaskArgs = syn::parse2(tokens).unwrap();
        assert!(args.dag.is_some());
        assert_eq!(args.retry_strategy.unwrap().value(), "patient");
    }

    #[test]
    fn test_parse_rollback_task_args_rejects_idempotent() {
        let tokens: TokenStream = quote! {
            dag = MyDag, idempotent = true
        };

        let result: syn::Result<RollbackTaskArgs> = syn::parse2(tokens);
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("implicitly idempotent"),
            "Expected 'implicitly idempotent' in error, got: {}",
            err_msg
        );
    }

    #[test]
    fn test_parse_rollback_task_args_rejects_depends_on() {
        let tokens: TokenStream = quote! {
            dag = MyDag, depends_on = [task_a]
        };

        let result: syn::Result<RollbackTaskArgs> = syn::parse2(tokens);
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("cannot have dependencies"),
            "Expected 'cannot have dependencies' in error, got: {}",
            err_msg
        );
    }

    #[test]
    fn test_parse_rollback_task_args_rejects_rollback() {
        let tokens: TokenStream = quote! {
            dag = MyDag, rollback = another_rollback
        };

        let result: syn::Result<RollbackTaskArgs> = syn::parse2(tokens);
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("cannot have their own rollback"));
    }

    #[test]
    fn test_parse_rollback_task_args_unknown() {
        let tokens: TokenStream = quote! {
            dag = MyDag, unknown = "value"
        };

        let result: syn::Result<RollbackTaskArgs> = syn::parse2(tokens);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("unknown argument"));
    }

    #[test]
    fn test_parse_rollback_task_args_duplicate() {
        let tokens: TokenStream = quote! {
            dag = MyDag, dag = OtherDag
        };

        let result: syn::Result<RollbackTaskArgs> = syn::parse2(tokens);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("duplicate"));
    }

    #[test]
    fn test_validate_async_passes() {
        let input: ItemFn = syn::parse_quote! {
            async fn my_rollback_task() {}
        };
        assert!(validate_async(&input).is_ok());
    }

    #[test]
    fn test_validate_async_fails_for_sync() {
        let input: ItemFn = syn::parse_quote! {
            fn my_rollback_task() {}
        };
        let result = validate_async(&input);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("must be async"));
    }
}
