//! Implementation of the `#[dag]` macro.

use proc_macro2::TokenStream;
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{DeriveInput, Ident, LitBool, LitInt, LitStr, Path, Token};

/// Parsed arguments for the `#[dag]` macro.
#[derive(Debug)]
pub struct DagArgs {
    pub name: Option<LitStr>,
    pub version: Option<LitStr>,
    pub retry: Option<LitInt>,
    /// If true, auto-register with global DagRegistry.
    /// Requires the struct to implement `serde::Deserialize`.
    pub auto_register: Option<LitBool>,
    /// If true, automatically re-run tasks whose output schema has changed on resume.
    /// Default is false.
    pub rerun_on_schema_mismatch: Option<LitBool>,
    /// List of trigger types that can initiate this DAG.
    pub triggers: Vec<Path>,
    /// Worker state type for Dep<T> extraction.
    /// If specified, tasks can use Dep<T> parameters to extract dependencies
    /// from the worker state via AsRef<T>.
    pub state: Option<Path>,
}

impl Parse for DagArgs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut name = None;
        let mut version = None;
        let mut retry = None;
        let mut auto_register = None;
        let mut rerun_on_schema_mismatch = None;
        let mut triggers = None;
        let mut state = None;

        let args = Punctuated::<DagArg, Token![,]>::parse_terminated(input)?;

        for arg in args {
            match arg.key.to_string().as_str() {
                "name" => {
                    if name.is_some() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `name` argument",
                        ));
                    }
                    name = Some(arg.value_str()?);
                }
                "version" => {
                    if version.is_some() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `version` argument",
                        ));
                    }
                    version = Some(arg.value_str()?);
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
                "auto_register" => {
                    if auto_register.is_some() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `auto_register` argument",
                        ));
                    }
                    auto_register = Some(arg.value_bool()?);
                }
                "rerun_on_schema_mismatch" => {
                    if rerun_on_schema_mismatch.is_some() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `rerun_on_schema_mismatch` argument",
                        ));
                    }
                    rerun_on_schema_mismatch = Some(arg.value_bool()?);
                }
                "triggers" => {
                    if triggers.is_some() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `triggers` argument",
                        ));
                    }
                    triggers = Some(arg.value_path_list()?);
                }
                "state" => {
                    if state.is_some() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `state` argument",
                        ));
                    }
                    state = Some(arg.value_path()?);
                }
                other => {
                    return Err(syn::Error::new_spanned(
                        arg.key,
                        format!("unknown argument `{}`", other),
                    ));
                }
            }
        }

        Ok(DagArgs {
            name,
            version,
            retry,
            auto_register,
            rerun_on_schema_mismatch,
            triggers: triggers.unwrap_or_default(),
            state,
        })
    }
}

/// A single key = value argument.
struct DagArg {
    key: Ident,
    value: syn::Expr,
}

impl Parse for DagArg {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let key: Ident = input.parse()?;
        let _: Token![=] = input.parse()?;
        let value: syn::Expr = input.parse()?;
        Ok(DagArg { key, value })
    }
}

impl DagArg {
    fn value_str(&self) -> syn::Result<LitStr> {
        match &self.value {
            syn::Expr::Lit(syn::ExprLit {
                lit: syn::Lit::Str(s),
                ..
            }) => Ok(s.clone()),
            _ => Err(syn::Error::new_spanned(
                &self.value,
                "expected string literal",
            )),
        }
    }

    fn value_int(&self) -> syn::Result<LitInt> {
        match &self.value {
            syn::Expr::Lit(syn::ExprLit {
                lit: syn::Lit::Int(i),
                ..
            }) => Ok(i.clone()),
            _ => Err(syn::Error::new_spanned(
                &self.value,
                "expected integer literal",
            )),
        }
    }

    fn value_bool(&self) -> syn::Result<LitBool> {
        match &self.value {
            syn::Expr::Lit(syn::ExprLit {
                lit: syn::Lit::Bool(b),
                ..
            }) => Ok(b.clone()),
            _ => Err(syn::Error::new_spanned(
                &self.value,
                "expected boolean literal",
            )),
        }
    }

    fn value_path_list(&self) -> syn::Result<Vec<Path>> {
        match &self.value {
            syn::Expr::Array(array) => {
                let mut paths = Vec::new();
                for elem in &array.elems {
                    match elem {
                        syn::Expr::Path(expr_path) => {
                            paths.push(expr_path.path.clone());
                        }
                        _ => {
                            return Err(syn::Error::new_spanned(
                                elem,
                                "expected type path (e.g., MyTrigger or crate::triggers::MyTrigger)",
                            ));
                        }
                    }
                }
                Ok(paths)
            }
            _ => Err(syn::Error::new_spanned(
                &self.value,
                "expected array of types (e.g., [Trigger1, Trigger2])",
            )),
        }
    }

    fn value_path(&self) -> syn::Result<Path> {
        match &self.value {
            syn::Expr::Path(expr_path) => Ok(expr_path.path.clone()),
            _ => Err(syn::Error::new_spanned(
                &self.value,
                "expected type path (e.g., MyState or crate::state::MyState)",
            )),
        }
    }
}

/// Validate that a version string matches the MAJOR.MINOR pattern.
fn validate_version(version: &LitStr) -> syn::Result<()> {
    let version_str = version.value();
    let parts: Vec<&str> = version_str.split('.').collect();

    // Must have exactly 2 parts (MAJOR.MINOR)
    if parts.len() != 2 {
        return Err(syn::Error::new_spanned(
            version,
            format!(
                "invalid version format '{}': expected MAJOR.MINOR (e.g., \"1.0\")",
                version_str
            ),
        ));
    }

    // Both parts must be valid non-negative integers
    for (i, part) in parts.iter().enumerate() {
        if part.is_empty() {
            return Err(syn::Error::new_spanned(
                version,
                format!(
                    "invalid version format '{}': {} component is empty",
                    version_str,
                    if i == 0 { "MAJOR" } else { "MINOR" }
                ),
            ));
        }
        if part.parse::<u32>().is_err() {
            return Err(syn::Error::new_spanned(
                version,
                format!(
                    "invalid version format '{}': {} must be a non-negative integer",
                    version_str,
                    if i == 0 { "MAJOR" } else { "MINOR" }
                ),
            ));
        }
    }

    Ok(())
}

/// Expand the `#[dag]` macro.
pub fn expand_dag(args: DagArgs, input: DeriveInput) -> syn::Result<TokenStream> {
    // Validate required arguments
    let name = args.name.ok_or_else(|| {
        syn::Error::new_spanned(&input.ident, "missing required `name` argument in #[dag]")
    })?;

    let version = args.version.ok_or_else(|| {
        syn::Error::new_spanned(
            &input.ident,
            "missing required `version` argument in #[dag]",
        )
    })?;

    // Validate version format (MAJOR.MINOR)
    validate_version(&version)?;

    // Get optional arguments with defaults
    let retry: u32 = args
        .retry
        .map(|lit| lit.base10_parse())
        .transpose()?
        .unwrap_or(1);

    // Auto-register is enabled by default, can be disabled with `auto_register = false`
    let auto_register: bool = args.auto_register.map(|lit| lit.value()).unwrap_or(true);

    // rerun_on_schema_mismatch defaults to false
    let rerun_on_schema_mismatch: bool = args
        .rerun_on_schema_mismatch
        .map(|lit| lit.value())
        .unwrap_or(false);

    let struct_name = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    let name_str = name.value();
    let version_str = version.value();

    // Parse version components for DagRegistration
    let version_parts: Vec<&str> = version_str.split('.').collect();
    let major: u32 = version_parts[0].parse().unwrap();
    let minor: u32 = version_parts[1].parse().unwrap();

    // Generate builder struct name
    let builder_name = Ident::new(&format!("{}Builder", struct_name), struct_name.span());

    // Generate auto-registration code (enabled by default)
    let auto_register_code = if auto_register {
        quote! {
            /// Auto-generated builder for [`#struct_name`] that implements [`DagBuilder`].
            ///
            /// This builder is registered with the global [`DagRegistry`] at link time
            /// via the `inventory` crate, enabling automatic DAG discovery and version
            /// resolution.
            #[doc(hidden)]
            pub struct #builder_name;

            impl pergamini_orchestrator::DagBuilder for #builder_name {
                fn build(
                    &self,
                    payload: &serde_json::Value,
                ) -> Result<pergamini_orchestrator::Dag, pergamini_orchestrator::DagBuildError> {
                    let ctx: #struct_name = serde_json::from_value(payload.clone())
                        .map_err(|e| pergamini_orchestrator::DagBuildError::BuildFailed(e.to_string()))?;
                    Ok(#struct_name::build_dag_from_context(ctx))
                }

                fn build_empty(&self) -> pergamini_orchestrator::Dag {
                    // Build DAG with default context for structure inspection.
                    // Requires the DAG struct to implement Default.
                    let ctx: #struct_name = Default::default();
                    #struct_name::build_dag_from_context(ctx)
                }
            }

            // Auto-register this DAG with the global registry at link time
            pergamini_orchestrator::inventory::submit! {
                pergamini_orchestrator::DagRegistration {
                    definition_fn: || {
                        pergamini_orchestrator::DagDefinition::new(
                            #name_str,
                            pergamini_orchestrator::Version::new(#major, #minor),
                            std::sync::Arc::new(#builder_name),
                        )
                    },
                }
            }
        }
    } else {
        quote! {}
    };

    // Generate trigger registration code for each trigger type
    let trigger_registrations: Vec<TokenStream> = args
        .triggers
        .iter()
        .map(|trigger_path| {
            // Get the trigger name from the path (last segment)
            let trigger_name = trigger_path
                .segments
                .last()
                .map(|seg| seg.ident.to_string())
                .unwrap_or_else(|| "UnknownTrigger".to_string());

            quote! {
                // Compile-time assertion that trigger type implements Trigger trait
                const _: () = {
                    fn __assert_trigger_impl<T: pergamini_orchestrator::Trigger>() {}
                    fn __check() { __assert_trigger_impl::<#trigger_path>(); }
                };

                pergamini_orchestrator::inventory::submit! {
                    pergamini_orchestrator::TriggerRegistration {
                        trigger_name: #trigger_name,
                        dag_name: #name_str,
                        execute: |input, ctx| {
                            Box::pin(async move {
                                // Deserialize input to the trigger's Input type
                                let typed_input: <#trigger_path as pergamini_orchestrator::Trigger>::Input =
                                    serde_json::from_value(input)?;
                                // Execute the trigger
                                let output = <#trigger_path as pergamini_orchestrator::Trigger>::execute(typed_input, ctx).await?;
                                // Serialize output back to JSON
                                Ok(serde_json::to_value(output)?)
                            })
                        },
                    }
                }
            }
        })
        .collect();

    let expanded = quote! {
        #input

        impl #impl_generics #struct_name #ty_generics #where_clause {
            /// The name of this DAG.
            pub const DAG_NAME: &'static str = #name_str;

            /// The version of this DAG (for recovery compatibility).
            pub const DAG_VERSION: &'static str = #version_str;

            /// Maximum retry attempts for the entire DAG.
            pub const MAX_RETRY: u32 = #retry;

            /// Whether to automatically re-run tasks on schema mismatch during resume.
            pub const RERUN_ON_SCHEMA_MISMATCH: bool = #rerun_on_schema_mismatch;

            /// Build a DAG by collecting all registered tasks for this DAG type.
            ///
            /// This method queries the `inventory` registry for all tasks that
            /// were registered with this DAG type's `TypeId`.
            pub fn into_dag(self) -> pergamini_orchestrator::Dag
            where
                Self: 'static,
            {
                Self::build_dag_from_context(self)
            }

            /// Internal method to build a DAG from an already-constructed context.
            fn build_dag_from_context(ctx_value: Self) -> pergamini_orchestrator::Dag
            where
                Self: 'static,
            {
                use std::any::Any;
                use std::collections::HashMap;
                use std::sync::Arc;

                let ctx: Arc<dyn Any + Send + Sync> = Arc::new(ctx_value);
                let mut dag = pergamini_orchestrator::Dag::new(Self::DAG_NAME)
                    .with_version(Self::DAG_VERSION)
                    .with_rerun_on_schema_mismatch(Self::RERUN_ON_SCHEMA_MISMATCH);

                if Self::MAX_RETRY > 1 {
                    dag = dag.with_max_attempts(Self::MAX_RETRY);
                }

                // Collect all tasks registered for this DAG type
                let registrations: Vec<_> =
                    pergamini_orchestrator::get_registrations_for::<Self>().collect();

                // First pass: add all tasks and build name -> id mapping
                let mut task_ids: HashMap<&str, pergamini_orchestrator::TaskId> = HashMap::new();

                for reg in &registrations {
                    let payload = (reg.payload_factory)(ctx.as_ref());

                    // Create TaskDefinition directly with the factory
                    // (no closure wrapper with placeholder values)
                    let task_def = pergamini_orchestrator::TaskDefinition::new(
                        reg.task_name,
                        ctx.clone(),
                        payload,
                        (reg.retry_config)(),
                        reg.rollback_task,
                        reg.factory,
                    )
                    .with_idempotent(reg.is_idempotent)
                    .with_rollback(reg.is_rollback)
                    .with_always_rerun(reg.always_rerun)
                    .with_rollback_on_retry(reg.rollback_on_retry)
                    .with_timeout_secs(reg.timeout_secs);

                    let id = dag.add_task(task_def);
                    task_ids.insert(reg.task_name, id);
                }

                // Second pass: wire up dependencies
                for reg in &registrations {
                    let task_id = task_ids[reg.task_name];
                    for dep_name in reg.depends_on {
                        let dep_id = task_ids.get(dep_name).unwrap_or_else(|| {
                            panic!(
                                "Task '{}' depends on unknown task '{}'",
                                reg.task_name, dep_name
                            )
                        });
                        dag.add_dependency(task_id, *dep_id);
                    }
                }

                dag
            }
        }

        #auto_register_code

        #(#trigger_registrations)*
    };

    // Generate HasWorkerState impl if state attribute is provided
    let has_worker_state_impl = args.state.as_ref().map(|state_type| {
        quote! {
            impl #impl_generics pergamini_orchestrator::HasWorkerState for #struct_name #ty_generics #where_clause {
                type State = #state_type;
            }
        }
    });

    let final_expanded = quote! {
        #expanded

        #has_worker_state_impl
    };

    Ok(final_expanded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_dag_args_all() {
        let tokens: TokenStream = quote! {
            name = "provision", version = "1.0", retry = 3
        };

        let args: DagArgs = syn::parse2(tokens).unwrap();
        assert_eq!(args.name.unwrap().value(), "provision");
        assert_eq!(args.version.unwrap().value(), "1.0");
        assert_eq!(args.retry.unwrap().base10_parse::<u32>().unwrap(), 3);
    }

    #[test]
    fn test_parse_dag_args_required_only() {
        let tokens: TokenStream = quote! {
            name = "deprovision", version = "2.0"
        };

        let args: DagArgs = syn::parse2(tokens).unwrap();
        assert_eq!(args.name.unwrap().value(), "deprovision");
        assert_eq!(args.version.unwrap().value(), "2.0");
        assert!(args.retry.is_none());
    }

    #[test]
    fn test_parse_dag_args_unknown() {
        let tokens: TokenStream = quote! {
            name = "test", version = "1.0", unknown = "value"
        };

        let result: syn::Result<DagArgs> = syn::parse2(tokens);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("unknown argument"));
    }

    #[test]
    fn test_parse_dag_args_duplicate() {
        let tokens: TokenStream = quote! {
            name = "test", name = "other", version = "1.0"
        };

        let result: syn::Result<DagArgs> = syn::parse2(tokens);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("duplicate"));
    }

    #[test]
    fn test_validate_version_valid() {
        let version: LitStr = syn::parse_quote!("1.0");
        assert!(validate_version(&version).is_ok());

        let version: LitStr = syn::parse_quote!("2.5");
        assert!(validate_version(&version).is_ok());

        let version: LitStr = syn::parse_quote!("10.20");
        assert!(validate_version(&version).is_ok());

        let version: LitStr = syn::parse_quote!("0.0");
        assert!(validate_version(&version).is_ok());
    }

    #[test]
    fn test_validate_version_invalid_format() {
        // Missing minor version
        let version: LitStr = syn::parse_quote!("1");
        let result = validate_version(&version);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("MAJOR.MINOR"));

        // Too many parts
        let version: LitStr = syn::parse_quote!("1.0.0");
        let result = validate_version(&version);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("MAJOR.MINOR"));

        // Empty string
        let version: LitStr = syn::parse_quote!("");
        let result = validate_version(&version);
        assert!(result.is_err());
    }

    #[test]
    fn test_validate_version_invalid_components() {
        // Non-numeric major
        let version: LitStr = syn::parse_quote!("a.0");
        let result = validate_version(&version);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("MAJOR"));

        // Non-numeric minor
        let version: LitStr = syn::parse_quote!("1.b");
        let result = validate_version(&version);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("MINOR"));

        // Empty major
        let version: LitStr = syn::parse_quote!(".0");
        let result = validate_version(&version);
        assert!(result.is_err());

        // Empty minor
        let version: LitStr = syn::parse_quote!("1.");
        let result = validate_version(&version);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_dag_args_rerun_on_schema_mismatch_true() {
        let tokens: TokenStream = quote! {
            name = "test", version = "1.0", rerun_on_schema_mismatch = true
        };

        let args: DagArgs = syn::parse2(tokens).unwrap();
        assert!(args.rerun_on_schema_mismatch.is_some());
        assert!(args.rerun_on_schema_mismatch.unwrap().value());
    }

    #[test]
    fn test_parse_dag_args_rerun_on_schema_mismatch_false() {
        let tokens: TokenStream = quote! {
            name = "test", version = "1.0", rerun_on_schema_mismatch = false
        };

        let args: DagArgs = syn::parse2(tokens).unwrap();
        assert!(args.rerun_on_schema_mismatch.is_some());
        assert!(!args.rerun_on_schema_mismatch.unwrap().value());
    }

    #[test]
    fn test_parse_dag_args_rerun_on_schema_mismatch_duplicate() {
        let tokens: TokenStream = quote! {
            name = "test", version = "1.0", rerun_on_schema_mismatch = true, rerun_on_schema_mismatch = false
        };

        let result: syn::Result<DagArgs> = syn::parse2(tokens);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("duplicate"));
    }

    #[test]
    fn test_parse_dag_args_triggers_single() {
        let tokens: TokenStream = quote! {
            name = "test", version = "1.0", triggers = [MyTrigger]
        };

        let args: DagArgs = syn::parse2(tokens).unwrap();
        assert_eq!(args.triggers.len(), 1);
        assert_eq!(
            args.triggers[0].segments.last().unwrap().ident.to_string(),
            "MyTrigger"
        );
    }

    #[test]
    fn test_parse_dag_args_triggers_multiple() {
        let tokens: TokenStream = quote! {
            name = "test", version = "1.0", triggers = [TriggerA, TriggerB, TriggerC]
        };

        let args: DagArgs = syn::parse2(tokens).unwrap();
        assert_eq!(args.triggers.len(), 3);
        assert_eq!(
            args.triggers[0].segments.last().unwrap().ident.to_string(),
            "TriggerA"
        );
        assert_eq!(
            args.triggers[1].segments.last().unwrap().ident.to_string(),
            "TriggerB"
        );
        assert_eq!(
            args.triggers[2].segments.last().unwrap().ident.to_string(),
            "TriggerC"
        );
    }

    #[test]
    fn test_parse_dag_args_triggers_with_path() {
        let tokens: TokenStream = quote! {
            name = "test", version = "1.0", triggers = [crate::triggers::MyTrigger]
        };

        let args: DagArgs = syn::parse2(tokens).unwrap();
        assert_eq!(args.triggers.len(), 1);
        // Full path should have 3 segments: crate, triggers, MyTrigger
        assert_eq!(args.triggers[0].segments.len(), 3);
        assert_eq!(
            args.triggers[0].segments.last().unwrap().ident.to_string(),
            "MyTrigger"
        );
    }

    #[test]
    fn test_parse_dag_args_triggers_empty() {
        let tokens: TokenStream = quote! {
            name = "test", version = "1.0", triggers = []
        };

        let args: DagArgs = syn::parse2(tokens).unwrap();
        assert!(args.triggers.is_empty());
    }

    #[test]
    fn test_parse_dag_args_triggers_duplicate() {
        let tokens: TokenStream = quote! {
            name = "test", version = "1.0", triggers = [A], triggers = [B]
        };

        let result: syn::Result<DagArgs> = syn::parse2(tokens);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("duplicate"));
    }

    #[test]
    fn test_parse_dag_args_no_triggers() {
        let tokens: TokenStream = quote! {
            name = "test", version = "1.0"
        };

        let args: DagArgs = syn::parse2(tokens).unwrap();
        assert!(args.triggers.is_empty());
    }

    #[test]
    fn test_parse_dag_args_state_simple() {
        let tokens: TokenStream = quote! {
            name = "test", version = "1.0", state = MyWorkerState
        };

        let args: DagArgs = syn::parse2(tokens).unwrap();
        assert!(args.state.is_some());
        let state = args.state.unwrap();
        assert_eq!(state.segments.len(), 1);
        assert_eq!(
            state.segments.last().unwrap().ident.to_string(),
            "MyWorkerState"
        );
    }

    #[test]
    fn test_parse_dag_args_state_with_path() {
        let tokens: TokenStream = quote! {
            name = "test", version = "1.0", state = crate::state::ProvisionWorkerState
        };

        let args: DagArgs = syn::parse2(tokens).unwrap();
        assert!(args.state.is_some());
        let state = args.state.unwrap();
        // Full path should have 3 segments: crate, state, ProvisionWorkerState
        assert_eq!(state.segments.len(), 3);
        assert_eq!(
            state.segments.last().unwrap().ident.to_string(),
            "ProvisionWorkerState"
        );
    }

    #[test]
    fn test_parse_dag_args_state_duplicate() {
        let tokens: TokenStream = quote! {
            name = "test", version = "1.0", state = StateA, state = StateB
        };

        let result: syn::Result<DagArgs> = syn::parse2(tokens);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("duplicate"));
    }

    #[test]
    fn test_parse_dag_args_no_state() {
        let tokens: TokenStream = quote! {
            name = "test", version = "1.0"
        };

        let args: DagArgs = syn::parse2(tokens).unwrap();
        assert!(args.state.is_none());
    }

    #[test]
    fn test_parse_dag_args_state_with_other_attrs() {
        let tokens: TokenStream = quote! {
            name = "provision",
            version = "2.0",
            retry = 3,
            state = MyState,
            triggers = [MyTrigger]
        };

        let args: DagArgs = syn::parse2(tokens).unwrap();
        assert_eq!(args.name.unwrap().value(), "provision");
        assert_eq!(args.version.unwrap().value(), "2.0");
        assert_eq!(args.retry.unwrap().base10_parse::<u32>().unwrap(), 3);
        assert!(args.state.is_some());
        assert_eq!(
            args.state
                .unwrap()
                .segments
                .last()
                .unwrap()
                .ident
                .to_string(),
            "MyState"
        );
        assert_eq!(args.triggers.len(), 1);
    }
}
