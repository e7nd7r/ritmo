//! Implementation of the `#[payload]` helper attribute for `#[task]`.
//!
//! The `#[payload]` attribute defines the initial JSON payload for a task.

use proc_macro2::TokenStream;
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{Expr, Ident, Lit, Path, Token};

/// Parsed payload fields from the `#[payload]` attribute.
#[derive(Debug, Default)]
pub struct PayloadFields {
    /// The key-value pairs that make up the payload.
    pub fields: Vec<PayloadField>,
}

impl PayloadFields {
    /// Check if the payload is empty.
    #[allow(dead_code)]
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    /// Generate the payload factory code.
    pub fn generate_payload_factory(&self, dag_type: &Path) -> TokenStream {
        if self.fields.is_empty() {
            // No payload defined, return empty JSON
            quote! {
                |_ctx: &dyn std::any::Any| -> serde_json::Value {
                    serde_json::json!({})
                }
            }
        } else {
            // Generate JSON with the specified fields
            let field_tokens: Vec<TokenStream> = self
                .fields
                .iter()
                .map(|f| {
                    let key = &f.key;
                    let key_str = key.to_string();
                    let value = &f.value.to_tokens();
                    quote! { #key_str: #value }
                })
                .collect();

            quote! {
                |ctx: &dyn std::any::Any| -> serde_json::Value {
                    let ctx = ctx
                        .downcast_ref::<#dag_type>()
                        .expect("Invalid DAG context type in payload_factory");
                    serde_json::json!({ #(#field_tokens),* })
                }
            }
        }
    }
}

impl Parse for PayloadFields {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let fields = Punctuated::<PayloadField, Token![,]>::parse_terminated(input)?;
        Ok(PayloadFields {
            fields: fields.into_iter().collect(),
        })
    }
}

/// A single key = value field in the payload.
#[derive(Debug)]
pub struct PayloadField {
    /// The key name (becomes the JSON key).
    pub key: Ident,
    /// The value expression.
    pub value: PayloadValue,
}

impl Parse for PayloadField {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let key: Ident = input.parse()?;
        let _: Token![=] = input.parse()?;
        let value: PayloadValue = input.parse()?;
        Ok(PayloadField { key, value })
    }
}

/// A value in a payload field.
#[derive(Debug)]
pub enum PayloadValue {
    /// A context field access like `ctx.tenant_id`.
    CtxField(Vec<Ident>),
    /// A string literal.
    String(String),
    /// An integer literal.
    Int(i64),
    /// A float literal.
    Float(f64),
    /// A boolean literal.
    Bool(bool),
}

impl PayloadValue {
    /// Convert the value to tokens for code generation.
    pub fn to_tokens(&self) -> TokenStream {
        match self {
            PayloadValue::CtxField(path) => {
                // Generate ctx.field1.field2... access
                let mut tokens = quote! { ctx };
                for field in path {
                    tokens = quote! { #tokens.#field };
                }
                tokens
            }
            PayloadValue::String(s) => quote! { #s },
            PayloadValue::Int(i) => quote! { #i },
            PayloadValue::Float(f) => quote! { #f },
            PayloadValue::Bool(b) => quote! { #b },
        }
    }
}

impl Parse for PayloadValue {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        // Try to parse a literal first
        if input.peek(Lit) {
            let lit: Lit = input.parse()?;
            return match lit {
                Lit::Str(s) => Ok(PayloadValue::String(s.value())),
                Lit::Int(i) => Ok(PayloadValue::Int(i.base10_parse()?)),
                Lit::Float(f) => Ok(PayloadValue::Float(f.base10_parse()?)),
                Lit::Bool(b) => Ok(PayloadValue::Bool(b.value())),
                _ => Err(syn::Error::new_spanned(
                    lit,
                    "unsupported literal type in payload",
                )),
            };
        }

        // Otherwise, parse as an expression (for ctx.field access)
        let expr: Expr = input.parse()?;

        // Extract field access path from the expression
        match extract_field_path(&expr) {
            Some(path) => Ok(PayloadValue::CtxField(path)),
            None => Err(syn::Error::new_spanned(
                expr,
                "expected literal or ctx.field access",
            )),
        }
    }
}

/// Extract field access path from an expression like `ctx.tenant_id.sub_field`.
fn extract_field_path(expr: &Expr) -> Option<Vec<Ident>> {
    match expr {
        Expr::Field(field_expr) => {
            // Get the member name
            let member = match &field_expr.member {
                syn::Member::Named(ident) => ident.clone(),
                syn::Member::Unnamed(_) => return None,
            };

            // Recursively get the base path
            match extract_field_path(&field_expr.base) {
                Some(mut path) => {
                    path.push(member);
                    Some(path)
                }
                None => {
                    // Check if base is `ctx`
                    if let Expr::Path(path_expr) = field_expr.base.as_ref() {
                        if path_expr.path.is_ident("ctx") {
                            return Some(vec![member]);
                        }
                    }
                    None
                }
            }
        }
        _ => None,
    }
}

/// Extract #[payload(...)] attributes from a list of attributes.
pub fn extract_payload_attrs(
    attrs: &[syn::Attribute],
) -> syn::Result<(PayloadFields, Vec<syn::Attribute>)> {
    let mut payload_fields = PayloadFields::default();
    let mut remaining_attrs = Vec::new();

    for attr in attrs {
        if attr.path().is_ident("payload") {
            // Parse the payload attribute
            let fields: PayloadFields = attr.parse_args()?;
            payload_fields.fields.extend(fields.fields);
        } else {
            remaining_attrs.push(attr.clone());
        }
    }

    Ok((payload_fields, remaining_attrs))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_payload_fields_literals() {
        let tokens: TokenStream = quote! {
            name = "test", count = 42, enabled = true
        };

        let fields: PayloadFields = syn::parse2(tokens).unwrap();
        assert_eq!(fields.fields.len(), 3);
        assert_eq!(fields.fields[0].key.to_string(), "name");
        assert_eq!(fields.fields[1].key.to_string(), "count");
        assert_eq!(fields.fields[2].key.to_string(), "enabled");

        match &fields.fields[0].value {
            PayloadValue::String(s) => assert_eq!(s, "test"),
            _ => panic!("expected string"),
        }
        match &fields.fields[1].value {
            PayloadValue::Int(i) => assert_eq!(*i, 42),
            _ => panic!("expected int"),
        }
        match &fields.fields[2].value {
            PayloadValue::Bool(b) => assert!(*b),
            _ => panic!("expected bool"),
        }
    }

    #[test]
    fn test_parse_payload_field_ctx_access() {
        let tokens: TokenStream = quote! {
            tenant_id = ctx.tenant_id
        };

        let fields: PayloadFields = syn::parse2(tokens).unwrap();
        assert_eq!(fields.fields.len(), 1);
        assert_eq!(fields.fields[0].key.to_string(), "tenant_id");

        match &fields.fields[0].value {
            PayloadValue::CtxField(path) => {
                assert_eq!(path.len(), 1);
                assert_eq!(path[0].to_string(), "tenant_id");
            }
            _ => panic!("expected ctx field access"),
        }
    }

    #[test]
    fn test_parse_payload_nested_field() {
        let tokens: TokenStream = quote! {
            id = ctx.config.database_id
        };

        let fields: PayloadFields = syn::parse2(tokens).unwrap();
        assert_eq!(fields.fields.len(), 1);

        match &fields.fields[0].value {
            PayloadValue::CtxField(path) => {
                assert_eq!(path.len(), 2);
                assert_eq!(path[0].to_string(), "config");
                assert_eq!(path[1].to_string(), "database_id");
            }
            _ => panic!("expected ctx field access"),
        }
    }

    #[test]
    fn test_parse_payload_mixed() {
        let tokens: TokenStream = quote! {
            tenant_id = ctx.tenant_id, resource_type = "neon_database", priority = 5
        };

        let fields: PayloadFields = syn::parse2(tokens).unwrap();
        assert_eq!(fields.fields.len(), 3);
    }

    #[test]
    fn test_payload_fields_empty() {
        let fields = PayloadFields::default();
        assert!(fields.is_empty());
    }

    #[test]
    fn test_generate_payload_factory_empty() {
        let fields = PayloadFields::default();
        let dag_type: Path = syn::parse_quote!(MyDag);
        let tokens = fields.generate_payload_factory(&dag_type);
        let code = tokens.to_string();
        // Check for empty json object (token spacing may vary)
        assert!(code.contains("json"));
        assert!(code.contains("{ }") || code.contains("{}"));
    }

    #[test]
    fn test_generate_payload_factory_with_fields() {
        let tokens: TokenStream = quote! {
            name = "test", tenant_id = ctx.tenant_id
        };
        let fields: PayloadFields = syn::parse2(tokens).unwrap();
        let dag_type: Path = syn::parse_quote!(MyDag);
        let factory_tokens = fields.generate_payload_factory(&dag_type);
        let code = factory_tokens.to_string();

        assert!(code.contains("downcast_ref"));
        assert!(code.contains("MyDag"));
    }
}
