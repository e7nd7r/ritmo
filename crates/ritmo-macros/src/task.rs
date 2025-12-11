//! Implementation of the `#[task]` macro.

use proc_macro2::TokenStream;
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{Ident, ItemFn, LitBool, LitInt, LitStr, Path, Token};

use crate::payload::{extract_payload_attrs, PayloadFields};
use crate::schema::Schema;

/// Parsed arguments for the `#[task]` macro.
#[derive(Debug)]
pub struct TaskArgs {
    /// The DAG type this task belongs to (required).
    pub dag: Option<Path>,
    /// Optional custom name (defaults to function name).
    pub name: Option<LitStr>,
    /// Task dependencies.
    pub depends_on: Vec<Ident>,
    /// The rollback task for this forward task (required if not idempotent).
    pub rollback: Option<Ident>,
    /// Override retry count.
    pub retry: Option<LitInt>,
    /// Retry strategy name: "none", "quick", "patient", "default".
    pub retry_strategy: Option<LitStr>,
    /// Version in which this task was deprecated (e.g., "1.5").
    pub deprecated_in: Option<LitStr>,
    /// Output schema for validating task results on resume.
    pub output_schema: Option<Schema>,
    /// Whether this task is idempotent (can be safely re-run).
    /// Default is false. Non-idempotent tasks must have a rollback.
    pub idempotent: Option<LitBool>,
    /// Whether this task should always re-run on resume.
    /// Default is false. When true, the task is reset to Pending on resume.
    pub always_rerun: Option<LitBool>,
}

impl Parse for TaskArgs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut dag = None;
        let mut name = None;
        let mut depends_on = Vec::new();
        let mut rollback = None;
        let mut retry = None;
        let mut retry_strategy = None;
        let mut deprecated_in = None;
        let mut output_schema = None;
        let mut idempotent = None;
        let mut always_rerun = None;

        let args = Punctuated::<TaskArg, Token![,]>::parse_terminated(input)?;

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
                "depends_on" => {
                    if !depends_on.is_empty() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `depends_on` argument",
                        ));
                    }
                    depends_on = arg.value_ident_list()?;
                }
                "rollback" => {
                    if rollback.is_some() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `rollback` argument",
                        ));
                    }
                    rollback = Some(arg.value_ident()?);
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
                "deprecated_in" => {
                    if deprecated_in.is_some() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `deprecated_in` argument",
                        ));
                    }
                    deprecated_in = Some(arg.value_str()?);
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
                    if idempotent.is_some() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `idempotent` argument",
                        ));
                    }
                    idempotent = Some(arg.value_bool()?);
                }
                "always_rerun" => {
                    if always_rerun.is_some() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `always_rerun` argument",
                        ));
                    }
                    always_rerun = Some(arg.value_bool()?);
                }
                other => {
                    return Err(syn::Error::new_spanned(
                        arg.key,
                        format!("unknown argument `{}`", other),
                    ));
                }
            }
        }

        Ok(TaskArgs {
            dag,
            name,
            depends_on,
            rollback,
            retry,
            retry_strategy,
            deprecated_in,
            output_schema,
            idempotent,
            always_rerun,
        })
    }
}

/// A single key = value argument.
struct TaskArg {
    key: Ident,
    value: TaskArgValue,
}

/// Possible values for task arguments.
enum TaskArgValue {
    /// A path like `MyDag` or `crate::MyDag` (also used for simple identifiers).
    Path(Path),
    /// A string literal like `"task_name"`.
    Str(LitStr),
    /// An integer literal like `5`.
    Int(LitInt),
    /// A boolean literal like `true` or `false`.
    Bool(LitBool),
    /// A list of identifiers like `[task_a, task_b]`.
    IdentList(Vec<Ident>),
    /// A schema definition like `{ name: string, count: number }`.
    Schema(Schema),
}

impl Parse for TaskArg {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let key: Ident = input.parse()?;
        let _: Token![=] = input.parse()?;

        // Try to parse the value based on what we see
        let value = if input.peek(syn::token::Bracket) {
            // It's a list: [a, b, c]
            let content;
            syn::bracketed!(content in input);
            let idents = Punctuated::<Ident, Token![,]>::parse_terminated(&content)?;
            TaskArgValue::IdentList(idents.into_iter().collect())
        } else if input.peek(syn::token::Brace) {
            // It's a schema: { field: type, ... }
            TaskArgValue::Schema(input.parse()?)
        } else if input.peek(LitStr) {
            TaskArgValue::Str(input.parse()?)
        } else if input.peek(LitInt) {
            TaskArgValue::Int(input.parse()?)
        } else if input.peek(syn::LitBool) {
            TaskArgValue::Bool(input.parse()?)
        } else {
            // Try path first (covers both simple idents and complex paths)
            let path: Path = input.parse()?;
            if path.segments.len() == 1 && path.segments[0].arguments.is_empty() {
                // Check if this is a boolean keyword (true/false)
                let ident_str = path.segments[0].ident.to_string();
                if ident_str == "true" {
                    TaskArgValue::Bool(LitBool::new(true, path.segments[0].ident.span()))
                } else if ident_str == "false" {
                    TaskArgValue::Bool(LitBool::new(false, path.segments[0].ident.span()))
                } else {
                    // Single identifier - could be either a path or ident depending on context
                    TaskArgValue::Path(path)
                }
            } else {
                TaskArgValue::Path(path)
            }
        };

        Ok(TaskArg { key, value })
    }
}

impl TaskArg {
    fn value_path(&self) -> syn::Result<Path> {
        match &self.value {
            TaskArgValue::Path(p) => Ok(p.clone()),
            _ => Err(syn::Error::new_spanned(
                &self.key,
                "expected path (e.g., MyDag or crate::MyDag)",
            )),
        }
    }

    fn value_str(&self) -> syn::Result<LitStr> {
        match &self.value {
            TaskArgValue::Str(s) => Ok(s.clone()),
            _ => Err(syn::Error::new_spanned(
                &self.key,
                "expected string literal",
            )),
        }
    }

    fn value_int(&self) -> syn::Result<LitInt> {
        match &self.value {
            TaskArgValue::Int(i) => Ok(i.clone()),
            _ => Err(syn::Error::new_spanned(
                &self.key,
                "expected integer literal",
            )),
        }
    }

    fn value_ident(&self) -> syn::Result<Ident> {
        match &self.value {
            TaskArgValue::Path(p) if p.segments.len() == 1 => Ok(p.segments[0].ident.clone()),
            _ => Err(syn::Error::new_spanned(&self.key, "expected identifier")),
        }
    }

    fn value_ident_list(&self) -> syn::Result<Vec<Ident>> {
        match &self.value {
            TaskArgValue::IdentList(list) => Ok(list.clone()),
            _ => Err(syn::Error::new_spanned(
                &self.key,
                "expected list of identifiers (e.g., [task_a, task_b])",
            )),
        }
    }

    fn value_schema(&self) -> syn::Result<Schema> {
        match &self.value {
            TaskArgValue::Schema(s) => Ok(s.clone()),
            _ => Err(syn::Error::new_spanned(
                &self.key,
                "expected schema definition (e.g., { name: string, count: number })",
            )),
        }
    }

    fn value_bool(&self) -> syn::Result<LitBool> {
        match &self.value {
            TaskArgValue::Bool(b) => Ok(b.clone()),
            _ => Err(syn::Error::new_spanned(
                &self.key,
                "expected boolean literal (true or false)",
            )),
        }
    }
}

/// Validate that a task function is async.
fn validate_async(input: &ItemFn) -> syn::Result<()> {
    if input.sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            input.sig.fn_token,
            "task functions must be async",
        ));
    }
    Ok(())
}

/// Validate that non-idempotent tasks have a rollback specified.
fn validate_idempotent_or_rollback(args: &TaskArgs, input: &ItemFn) -> syn::Result<()> {
    let is_idempotent = args.idempotent.as_ref().map(|b| b.value()).unwrap_or(false);
    let has_rollback = args.rollback.is_some();

    if !is_idempotent && !has_rollback {
        return Err(syn::Error::new_spanned(
            &input.sig.ident,
            "non-idempotent task must have a `rollback` task specified. Either add `rollback = my_rollback_task` or mark the task as `idempotent = true`",
        ));
    }
    Ok(())
}

/// Expand the `#[task]` macro.
pub fn expand_task(args: TaskArgs, input: ItemFn) -> syn::Result<TokenStream> {
    // Validate task function is async (before moving any args)
    validate_async(&input)?;

    // Validate that non-idempotent tasks have rollback specified
    validate_idempotent_or_rollback(&args, &input)?;

    // Validate required arguments
    let dag_type = args.dag.ok_or_else(|| {
        syn::Error::new_spanned(
            &input.sig.ident,
            "missing required `dag` argument in #[task]",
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

    // Build depends_on as a static slice
    let depends_on_strings: Vec<String> = args.depends_on.iter().map(|i| i.to_string()).collect();
    let depends_on_tokens = if depends_on_strings.is_empty() {
        quote! { &[] }
    } else {
        quote! { &[#(#depends_on_strings),*] }
    };

    // Build rollback (points to the rollback task for this forward task)
    // Also generate the rollback struct name for compile-time validation
    let (rollback_tokens, rollback_check_tokens) = match &args.rollback {
        Some(ident) => {
            let name = ident.to_string();
            // Generate the __Rollback_PascalCase struct name to check
            let pascal_case: String = name
                .split('_')
                .map(|part| {
                    let mut chars = part.chars();
                    match chars.next() {
                        None => String::new(),
                        Some(first) => first.to_uppercase().chain(chars).collect(),
                    }
                })
                .collect();
            let rollback_struct_name =
                syn::Ident::new(&format!("__Rollback_{}", pascal_case), ident.span());

            let tokens = quote! { Some(#name) };
            // Generate compile-time check that the rollback task implements RollbackTask
            let check = quote! {
                const _: () = {
                    fn __assert_rollback_task<T: pergamini_orchestrator::RollbackTask>() {}
                    fn __check() {
                        __assert_rollback_task::<#rollback_struct_name>();
                    }
                };
            };
            (tokens, check)
        }
        None => (quote! { None }, quote! {}),
    };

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

    // Build deprecated_in tokens
    let deprecated_in_tokens = match &args.deprecated_in {
        Some(version) => {
            let version_str = version.value();
            quote! { Some(#version_str) }
        }
        None => quote! { None },
    };

    // Build is_idempotent tokens (default is false)
    let is_idempotent = args.idempotent.map(|lit| lit.value()).unwrap_or(false);

    // Build always_rerun tokens (default is false)
    let always_rerun = args.always_rerun.map(|lit| lit.value()).unwrap_or(false);

    // Generate compile-time deprecation warning if deprecated_in is set
    let deprecation_warning = if let Some(version) = &args.deprecated_in {
        let version_str = version.value();
        let warning = proc_macro_warning::Warning::new_deprecated(format!("Task{}", task_name))
            .old(format!(
                "task `{}` (deprecated in v{})",
                task_name, version_str
            ))
            .new("a non-deprecated task, or remove this task in the next major version")
            .span(input.sig.ident.span())
            .build_or_panic();

        quote! { #warning }
    } else {
        quote! {}
    };

    // Generate the registration
    let expanded = quote! {
        #clean_fn

        #deprecation_warning

        #rollback_check_tokens

        ::inventory::submit! {
            pergamini_orchestrator::TaskRegistration {
                dag_type_id: std::any::TypeId::of::<#dag_type>(),
                task_name: #task_name,
                depends_on: #depends_on_tokens,
                rollback_task: #rollback_tokens,
                deprecated_in: #deprecated_in_tokens,
                is_idempotent: #is_idempotent,
                is_rollback: false,
                always_rerun: #always_rerun,
                retry_config: #retry_config_tokens,
                factory: |ctx: std::sync::Arc<dyn std::any::Any + Send + Sync>,
                          events: pergamini_orchestrator::EventSender|
                         -> futures::future::BoxFuture<'static, pergamini_orchestrator::TaskResult<serde_json::Value>> {
                    Box::pin(async move {
                        let ctx = ctx
                            .downcast_ref::<#dag_type>()
                            .expect(concat!("Invalid DAG context type for task ", #task_name));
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

/// Expand the `#[task]` macro with explicit payload fields (for testing).
#[allow(dead_code)]
pub fn expand_task_with_payload(
    args: TaskArgs,
    input: ItemFn,
    payload_fields: PayloadFields,
) -> syn::Result<TokenStream> {
    // Validate required arguments
    let dag_type = args.dag.ok_or_else(|| {
        syn::Error::new_spanned(
            &input.sig.ident,
            "missing required `dag` argument in #[task]",
        )
    })?;

    // Get the function name
    let fn_name = &input.sig.ident;
    let fn_name_str = fn_name.to_string();

    // Determine the task name (custom or default to fn name)
    let task_name = args
        .name
        .map(|s| s.value())
        .unwrap_or_else(|| fn_name_str.clone());

    // Build depends_on as a static slice
    let depends_on_strings: Vec<String> = args.depends_on.iter().map(|i| i.to_string()).collect();
    let depends_on_tokens = if depends_on_strings.is_empty() {
        quote! { &[] }
    } else {
        quote! { &[#(#depends_on_strings),*] }
    };

    // Build rollback (points to the rollback task for this forward task)
    let rollback_tokens = match &args.rollback {
        Some(ident) => {
            let name = ident.to_string();
            quote! { Some(#name) }
        }
        None => quote! { None },
    };

    // Build retry config factory (function pointer to allow static context)
    let retry_config_tokens = quote! { pergamini_orchestrator::RetryConfig::default };

    // Generate payload factory
    let payload_factory_tokens = payload_fields.generate_payload_factory(&dag_type);

    // Build deprecated_in tokens
    let deprecated_in_tokens = match &args.deprecated_in {
        Some(version) => {
            let version_str = version.value();
            quote! { Some(#version_str) }
        }
        None => quote! { None },
    };

    // Build is_idempotent tokens (default is false)
    let is_idempotent = args.idempotent.map(|lit| lit.value()).unwrap_or(false);

    // Build always_rerun tokens (default is false)
    let always_rerun = args.always_rerun.map(|lit| lit.value()).unwrap_or(false);

    // Generate the registration
    let expanded = quote! {
        #input

        ::inventory::submit! {
            pergamini_orchestrator::TaskRegistration {
                dag_type_id: std::any::TypeId::of::<#dag_type>(),
                task_name: #task_name,
                depends_on: #depends_on_tokens,
                rollback_task: #rollback_tokens,
                deprecated_in: #deprecated_in_tokens,
                is_idempotent: #is_idempotent,
                is_rollback: false,
                always_rerun: #always_rerun,
                retry_config: #retry_config_tokens,
                factory: |ctx: std::sync::Arc<dyn std::any::Any + Send + Sync>,
                          events: pergamini_orchestrator::EventSender|
                         -> futures::future::BoxFuture<'static, pergamini_orchestrator::TaskResult<serde_json::Value>> {
                    Box::pin(async move {
                        let ctx = ctx
                            .downcast_ref::<#dag_type>()
                            .expect(concat!("Invalid DAG context type for task ", #task_name));
                        #fn_name(ctx, events).await
                    })
                },
                payload_factory: #payload_factory_tokens,
                output_schema: || None,
            }
        }
    };

    Ok(expanded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_task_args_all() {
        let tokens: TokenStream = quote! {
            dag = MyDag, name = "custom_name", depends_on = [task_a, task_b], retry_strategy = "patient"
        };

        let args: TaskArgs = syn::parse2(tokens).unwrap();
        assert!(args.dag.is_some());
        assert_eq!(args.name.unwrap().value(), "custom_name");
        assert_eq!(args.depends_on.len(), 2);
        assert_eq!(args.depends_on[0].to_string(), "task_a");
        assert_eq!(args.depends_on[1].to_string(), "task_b");
        assert_eq!(args.retry_strategy.unwrap().value(), "patient");
    }

    #[test]
    fn test_parse_task_args_minimal() {
        let tokens: TokenStream = quote! {
            dag = ProvisionDag
        };

        let args: TaskArgs = syn::parse2(tokens).unwrap();
        assert!(args.dag.is_some());
        assert!(args.name.is_none());
        assert!(args.depends_on.is_empty());
        assert!(args.rollback.is_none());
        assert!(args.retry.is_none());
        assert!(args.retry_strategy.is_none());
        assert!(args.deprecated_in.is_none());
        assert!(args.output_schema.is_none());
        assert!(args.idempotent.is_none());
        assert!(args.always_rerun.is_none());
    }

    #[test]
    fn test_parse_task_args_deprecated_in() {
        let tokens: TokenStream = quote! {
            dag = MyDag, deprecated_in = "1.5"
        };

        let args: TaskArgs = syn::parse2(tokens).unwrap();
        assert!(args.dag.is_some());
        assert_eq!(args.deprecated_in.unwrap().value(), "1.5");
    }

    #[test]
    fn test_parse_task_args_deprecated_in_duplicate() {
        let tokens: TokenStream = quote! {
            dag = MyDag, deprecated_in = "1.5", deprecated_in = "2.0"
        };

        let result: syn::Result<TaskArgs> = syn::parse2(tokens);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("duplicate"));
    }

    #[test]
    fn test_parse_task_args_rollback() {
        let tokens: TokenStream = quote! {
            dag = MyDag, rollback = rollback_create_database
        };

        let args: TaskArgs = syn::parse2(tokens).unwrap();
        assert!(args.dag.is_some());
        assert_eq!(
            args.rollback.unwrap().to_string(),
            "rollback_create_database"
        );
    }

    #[test]
    fn test_parse_task_args_retry_count() {
        let tokens: TokenStream = quote! {
            dag = MyDag, retry = 5
        };

        let args: TaskArgs = syn::parse2(tokens).unwrap();
        assert!(args.dag.is_some());
        assert_eq!(args.retry.unwrap().base10_parse::<u32>().unwrap(), 5);
    }

    #[test]
    fn test_parse_task_args_unknown() {
        let tokens: TokenStream = quote! {
            dag = MyDag, unknown = "value"
        };

        let result: syn::Result<TaskArgs> = syn::parse2(tokens);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("unknown argument"));
    }

    #[test]
    fn test_parse_task_args_duplicate() {
        let tokens: TokenStream = quote! {
            dag = MyDag, dag = OtherDag
        };

        let result: syn::Result<TaskArgs> = syn::parse2(tokens);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("duplicate"));
    }

    #[test]
    fn test_parse_task_args_path_with_module() {
        let tokens: TokenStream = quote! {
            dag = crate::dags::MyDag
        };

        let args: TaskArgs = syn::parse2(tokens).unwrap();
        let dag_path = args.dag.unwrap();
        assert_eq!(dag_path.segments.len(), 3);
    }

    #[test]
    fn test_validate_async_passes() {
        let input: ItemFn = syn::parse_quote! {
            async fn my_task() {}
        };
        assert!(validate_async(&input).is_ok());
    }

    #[test]
    fn test_validate_async_fails_for_sync() {
        let input: ItemFn = syn::parse_quote! {
            fn my_task() {}
        };
        let result = validate_async(&input);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("must be async"));
    }

    #[test]
    fn test_validate_idempotent_or_rollback() {
        let input: ItemFn = syn::parse_quote! {
            async fn my_task() {}
        };

        // idempotent = true is OK (no rollback needed)
        let args = TaskArgs {
            dag: Some(syn::parse_quote!(MyDag)),
            name: None,
            depends_on: vec![],
            rollback: None,
            retry: None,
            retry_strategy: None,
            deprecated_in: None,
            output_schema: None,
            idempotent: Some(syn::parse_quote!(true)),
            always_rerun: None,
        };
        assert!(validate_idempotent_or_rollback(&args, &input).is_ok());

        // rollback specified is OK (even if idempotent is false/not set)
        let args = TaskArgs {
            dag: Some(syn::parse_quote!(MyDag)),
            name: None,
            depends_on: vec![],
            rollback: Some(syn::parse_quote!(my_rollback)),
            retry: None,
            retry_strategy: None,
            deprecated_in: None,
            output_schema: None,
            idempotent: None,
            always_rerun: None,
        };
        assert!(validate_idempotent_or_rollback(&args, &input).is_ok());

        // Neither idempotent nor rollback is an error
        let args = TaskArgs {
            dag: Some(syn::parse_quote!(MyDag)),
            name: None,
            depends_on: vec![],
            rollback: None,
            retry: None,
            retry_strategy: None,
            deprecated_in: None,
            output_schema: None,
            idempotent: None,
            always_rerun: None,
        };
        let result = validate_idempotent_or_rollback(&args, &input);
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("non-idempotent task must have a `rollback`"));

        // idempotent = false without rollback is also an error
        let args = TaskArgs {
            dag: Some(syn::parse_quote!(MyDag)),
            name: None,
            depends_on: vec![],
            rollback: None,
            retry: None,
            retry_strategy: None,
            deprecated_in: None,
            output_schema: None,
            idempotent: Some(syn::parse_quote!(false)),
            always_rerun: None,
        };
        let result = validate_idempotent_or_rollback(&args, &input);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_task_args_output_schema() {
        let tokens: TokenStream = quote! {
            dag = MyDag, output_schema = {
                name: string,
                count: number,
                enabled: boolean,
            }
        };

        let args: TaskArgs = syn::parse2(tokens).unwrap();
        assert!(args.dag.is_some());
        assert!(args.output_schema.is_some());

        let schema = args.output_schema.unwrap();
        assert_eq!(schema.fields.len(), 3);
        assert_eq!(schema.fields[0].name.to_string(), "name");
        assert_eq!(schema.fields[1].name.to_string(), "count");
        assert_eq!(schema.fields[2].name.to_string(), "enabled");
    }

    #[test]
    fn test_parse_task_args_output_schema_complex() {
        let tokens: TokenStream = quote! {
            dag = MyDag, output_schema = {
                db_url: string,
                port: number,
                tags: [string],
                metadata: {
                    created_by: string,
                    version: number,
                },
                config?: object,
            }
        };

        let args: TaskArgs = syn::parse2(tokens).unwrap();
        let schema = args.output_schema.unwrap();
        assert_eq!(schema.fields.len(), 5);

        // Check config is optional
        assert!(schema.fields[4].optional);
        assert_eq!(schema.fields[4].name.to_string(), "config");
    }

    #[test]
    fn test_parse_task_args_idempotent_true() {
        let tokens: TokenStream = quote! {
            dag = MyDag, idempotent = true
        };

        let args: TaskArgs = syn::parse2(tokens).unwrap();
        assert!(args.dag.is_some());
        assert!(args.idempotent.is_some());
        assert!(args.idempotent.unwrap().value());
    }

    #[test]
    fn test_parse_task_args_idempotent_false() {
        let tokens: TokenStream = quote! {
            dag = MyDag, idempotent = false
        };

        let args: TaskArgs = syn::parse2(tokens).unwrap();
        assert!(args.dag.is_some());
        assert!(args.idempotent.is_some());
        assert!(!args.idempotent.unwrap().value());
    }

    #[test]
    fn test_parse_task_args_idempotent_duplicate() {
        let tokens: TokenStream = quote! {
            dag = MyDag, idempotent = true, idempotent = false
        };

        let result: syn::Result<TaskArgs> = syn::parse2(tokens);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("duplicate"));
    }

    #[test]
    fn test_parse_task_args_idempotent_with_other_attrs() {
        let tokens: TokenStream = quote! {
            dag = MyDag, name = "my_task", idempotent = true, retry = 5
        };

        let args: TaskArgs = syn::parse2(tokens).unwrap();
        assert!(args.dag.is_some());
        assert_eq!(args.name.unwrap().value(), "my_task");
        assert!(args.idempotent.unwrap().value());
        assert_eq!(args.retry.unwrap().base10_parse::<u32>().unwrap(), 5);
    }

    #[test]
    fn test_parse_task_args_always_rerun_true() {
        let tokens: TokenStream = quote! {
            dag = MyDag, idempotent = true, always_rerun = true
        };

        let args: TaskArgs = syn::parse2(tokens).unwrap();
        assert!(args.dag.is_some());
        assert!(args.always_rerun.is_some());
        assert!(args.always_rerun.unwrap().value());
    }

    #[test]
    fn test_parse_task_args_always_rerun_false() {
        let tokens: TokenStream = quote! {
            dag = MyDag, idempotent = true, always_rerun = false
        };

        let args: TaskArgs = syn::parse2(tokens).unwrap();
        assert!(args.dag.is_some());
        assert!(args.always_rerun.is_some());
        assert!(!args.always_rerun.unwrap().value());
    }

    #[test]
    fn test_parse_task_args_always_rerun_duplicate() {
        let tokens: TokenStream = quote! {
            dag = MyDag, idempotent = true, always_rerun = true, always_rerun = false
        };

        let result: syn::Result<TaskArgs> = syn::parse2(tokens);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("duplicate"));
    }
}
