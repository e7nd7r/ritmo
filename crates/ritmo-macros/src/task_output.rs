//! Derive macros for TaskOutput and TriggerOutput traits.
//!
//! Generates OutputSchema from struct fields with automatic type mapping.

use proc_macro2::TokenStream;
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::{Data, DeriveInput, Fields, GenericArgument, LitStr, PathArguments, Result, Token, Type};

/// Which output trait to implement.
#[derive(Clone, Copy)]
pub enum OutputTraitKind {
    TaskOutput,
    TriggerOutput,
}

impl OutputTraitKind {
    fn trait_name(&self) -> &'static str {
        match self {
            OutputTraitKind::TaskOutput => "TaskOutput",
            OutputTraitKind::TriggerOutput => "TriggerOutput",
        }
    }

    fn attr_name(&self) -> &'static str {
        match self {
            OutputTraitKind::TaskOutput => "task_output",
            OutputTraitKind::TriggerOutput => "trigger_output",
        }
    }
}

/// Container attributes parsed from `#[task_output(...)]` or `#[trigger_output(...)]`.
struct ContainerAttrs {
    /// The crate path to use (defaults to `pergamini_orchestrator`).
    crate_path: syn::Path,
}

impl Default for ContainerAttrs {
    fn default() -> Self {
        Self {
            crate_path: syn::parse_quote!(pergamini_orchestrator),
        }
    }
}

/// Parser for the contents of `#[task_output(crate = "...")]` or `#[trigger_output(crate = "...")]`
struct OutputAttrArgs {
    crate_path: syn::Path,
}

impl Parse for OutputAttrArgs {
    fn parse(input: ParseStream) -> Result<Self> {
        let mut crate_path: syn::Path = syn::parse_quote!(pergamini_orchestrator);

        while !input.is_empty() {
            let ident: syn::Ident = input.parse()?;
            if ident == "crate" {
                let _: Token![=] = input.parse()?;
                let lit: LitStr = input.parse()?;
                crate_path = lit.parse()?;
            } else {
                return Err(syn::Error::new_spanned(
                    ident,
                    "unknown attribute, expected `crate`",
                ));
            }

            // Handle trailing comma
            if input.peek(Token![,]) {
                let _: Token![,] = input.parse()?;
            }
        }

        Ok(OutputAttrArgs { crate_path })
    }
}

impl ContainerAttrs {
    fn from_derive_input(input: &DeriveInput, kind: OutputTraitKind) -> Result<Self> {
        let mut attrs = Self::default();
        let attr_name = kind.attr_name();

        for attr in &input.attrs {
            if attr.path().is_ident(attr_name) {
                let args: OutputAttrArgs = attr.parse_args()?;
                attrs.crate_path = args.crate_path;
            }
        }

        Ok(attrs)
    }
}

/// Expand the TaskOutput derive macro.
pub fn expand_task_output(input: DeriveInput) -> Result<TokenStream> {
    expand_output_derive(input, OutputTraitKind::TaskOutput)
}

/// Expand the TriggerOutput derive macro.
pub fn expand_trigger_output(input: DeriveInput) -> Result<TokenStream> {
    expand_output_derive(input, OutputTraitKind::TriggerOutput)
}

/// Shared implementation for TaskOutput and TriggerOutput derive macros.
fn expand_output_derive(input: DeriveInput, kind: OutputTraitKind) -> Result<TokenStream> {
    let attrs = ContainerAttrs::from_derive_input(&input, kind)?;
    let crate_path = &attrs.crate_path;
    let trait_name = kind.trait_name();

    let name = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    let fields = match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) => &fields.named,
            Fields::Unnamed(_) => {
                return Err(syn::Error::new_spanned(
                    &input,
                    format!(
                        "{} can only be derived for structs with named fields",
                        trait_name
                    ),
                ));
            }
            Fields::Unit => {
                return Err(syn::Error::new_spanned(
                    &input,
                    format!("{} cannot be derived for unit structs", trait_name),
                ));
            }
        },
        Data::Enum(_) => {
            return Err(syn::Error::new_spanned(
                &input,
                format!("{} can only be derived for structs, not enums", trait_name),
            ));
        }
        Data::Union(_) => {
            return Err(syn::Error::new_spanned(
                &input,
                format!("{} can only be derived for structs, not unions", trait_name),
            ));
        }
    };

    let field_entries: Vec<TokenStream> = fields
        .iter()
        .map(|field| {
            let field_name = field.ident.as_ref().unwrap();
            let field_name_str = field_name.to_string();
            let (schema_type, optional) = type_to_schema(&field.ty, crate_path, kind);

            if optional {
                quote! {
                    (#field_name_str, #crate_path::SchemaField::optional(#schema_type))
                }
            } else {
                quote! {
                    (#field_name_str, #crate_path::SchemaField::required(#schema_type))
                }
            }
        })
        .collect();

    // Generate the trait path based on kind
    let trait_path = match kind {
        OutputTraitKind::TaskOutput => quote! { #crate_path::TaskOutput },
        OutputTraitKind::TriggerOutput => quote! { #crate_path::TriggerOutput },
    };

    Ok(quote! {
        impl #impl_generics #trait_path for #name #ty_generics #where_clause {
            fn output_schema() -> #crate_path::OutputSchema {
                #crate_path::OutputSchema::object([
                    #(#field_entries),*
                ])
            }
        }
    })
}

/// Convert a Rust type to a SchemaType token stream.
/// Returns (schema_type, is_optional).
fn type_to_schema(ty: &Type, crate_path: &syn::Path, kind: OutputTraitKind) -> (TokenStream, bool) {
    match ty {
        Type::Path(type_path) => {
            let path = &type_path.path;

            // Get the last segment of the path (e.g., "String" from "std::string::String")
            if let Some(segment) = path.segments.last() {
                let ident = &segment.ident;
                let ident_str = ident.to_string();

                // Check for Option<T>
                if ident_str == "Option" {
                    if let PathArguments::AngleBracketed(args) = &segment.arguments {
                        if let Some(GenericArgument::Type(inner_ty)) = args.args.first() {
                            let (inner_schema, _) = type_to_schema(inner_ty, crate_path, kind);
                            return (inner_schema, true);
                        }
                    }
                    // Fallback for Option without parseable inner type
                    return (quote! { #crate_path::SchemaType::AnyObject }, true);
                }

                // Check for Vec<T>
                if ident_str == "Vec" {
                    if let PathArguments::AngleBracketed(args) = &segment.arguments {
                        if let Some(GenericArgument::Type(inner_ty)) = args.args.first() {
                            let (inner_schema, _) = type_to_schema(inner_ty, crate_path, kind);
                            return (
                                quote! { #crate_path::SchemaType::Array(Box::new(#inner_schema)) },
                                false,
                            );
                        }
                    }
                    // Fallback for Vec without parseable inner type
                    return (quote! { #crate_path::SchemaType::AnyArray }, false);
                }

                // Primitive type mappings
                match ident_str.as_str() {
                    // String types
                    "String" | "str" => {
                        return (quote! { #crate_path::SchemaType::String }, false);
                    }
                    // Number types
                    "i8" | "i16" | "i32" | "i64" | "i128" | "isize" | "u8" | "u16" | "u32"
                    | "u64" | "u128" | "usize" | "f32" | "f64" => {
                        return (quote! { #crate_path::SchemaType::Number }, false);
                    }
                    // Boolean
                    "bool" => {
                        return (quote! { #crate_path::SchemaType::Boolean }, false);
                    }
                    // serde_json::Value - treat as any object
                    "Value" => {
                        return (quote! { #crate_path::SchemaType::AnyObject }, false);
                    }
                    _ => {
                        // For other types, assume they implement the same output trait
                        // and call their schema. This handles nested structs.
                        let trait_path = match kind {
                            OutputTraitKind::TaskOutput => {
                                quote! { #crate_path::TaskOutput }
                            }
                            OutputTraitKind::TriggerOutput => {
                                quote! { #crate_path::TriggerOutput }
                            }
                        };
                        return (
                            quote! {
                                <#ty as #trait_path>::output_schema().root
                            },
                            false,
                        );
                    }
                }
            }

            // Fallback: treat as any object
            (quote! { #crate_path::SchemaType::AnyObject }, false)
        }
        Type::Reference(type_ref) => {
            // Handle &str
            if let Type::Path(type_path) = type_ref.elem.as_ref() {
                if let Some(segment) = type_path.path.segments.last() {
                    if segment.ident == "str" {
                        return (quote! { #crate_path::SchemaType::String }, false);
                    }
                }
            }
            // For other references, recurse into the inner type
            type_to_schema(&type_ref.elem, crate_path, kind)
        }
        _ => {
            // Fallback: treat as any object
            (quote! { #crate_path::SchemaType::AnyObject }, false)
        }
    }
}
