//! Implementation of the `#[dag]` macro.

use proc_macro2::TokenStream;
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{DeriveInput, Ident, LitBool, LitInt, LitStr, Token};

/// Parsed arguments for the `#[dag]` macro.
#[derive(Debug)]
pub struct DagArgs {
    pub name: Option<LitStr>,
    pub version: Option<LitStr>,
    pub retry: Option<LitInt>,
    pub idempotent: Option<LitBool>,
}

impl Parse for DagArgs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut name = None;
        let mut version = None;
        let mut retry = None;
        let mut idempotent = None;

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
                "idempotent" => {
                    if idempotent.is_some() {
                        return Err(syn::Error::new_spanned(
                            arg.key,
                            "duplicate `idempotent` argument",
                        ));
                    }
                    idempotent = Some(arg.value_bool()?);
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
            idempotent,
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

    let idempotent: bool = args.idempotent.map(|lit| lit.value()).unwrap_or(false);

    let struct_name = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    let name_str = name.value();
    let version_str = version.value();

    let expanded = quote! {
        #input

        impl #impl_generics #struct_name #ty_generics #where_clause {
            /// The name of this DAG.
            pub const DAG_NAME: &'static str = #name_str;

            /// The version of this DAG (for recovery compatibility).
            pub const DAG_VERSION: &'static str = #version_str;

            /// Maximum retry attempts for the entire DAG.
            pub const MAX_RETRY: u32 = #retry;

            /// Whether this DAG is idempotent (safe to re-run).
            pub const IS_IDEMPOTENT: bool = #idempotent;

            /// Build a DAG by collecting all registered tasks for this DAG type.
            ///
            /// This method queries the `inventory` registry for all tasks that
            /// were registered with this DAG type's `TypeId`.
            pub fn into_dag(self) -> pergamini_orchestrator::Dag
            where
                Self: 'static,
            {
                use std::any::Any;
                use std::collections::HashMap;
                use std::sync::Arc;

                let ctx: Arc<dyn Any + Send + Sync> = Arc::new(self);
                let mut dag = pergamini_orchestrator::Dag::new(Self::DAG_NAME)
                    .with_version(Self::DAG_VERSION);

                if Self::IS_IDEMPOTENT {
                    dag = dag.idempotent();
                }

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
                    let task_ctx = ctx.clone();
                    let factory = reg.factory;

                    let task = pergamini_orchestrator::Task::new(
                        reg.task_name,
                        payload,
                        reg.retry_config.clone(),
                        reg.rollback_for,
                        move |events| factory(task_ctx.clone(), events),
                    );

                    let id = dag.add_task(task);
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
    };

    Ok(expanded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_dag_args_all() {
        let tokens: TokenStream = quote! {
            name = "provision", version = "1.0", retry = 3, idempotent = true
        };

        let args: DagArgs = syn::parse2(tokens).unwrap();
        assert_eq!(args.name.unwrap().value(), "provision");
        assert_eq!(args.version.unwrap().value(), "1.0");
        assert_eq!(args.retry.unwrap().base10_parse::<u32>().unwrap(), 3);
        assert!(args.idempotent.unwrap().value());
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
        assert!(args.idempotent.is_none());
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
}
