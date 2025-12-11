//! Derive macro for TaskOutput trait.
//!
//! Generates OutputSchema from struct fields with automatic type mapping.

use proc_macro2::TokenStream;
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::{Data, DeriveInput, Fields, GenericArgument, LitStr, PathArguments, Result, Token, Type};

/// Container attributes parsed from `#[task_output(...)]`.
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

/// Parser for the contents of `#[task_output(crate = "...")]`
struct TaskOutputAttrArgs {
    crate_path: syn::Path,
}

impl Parse for TaskOutputAttrArgs {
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

        Ok(TaskOutputAttrArgs { crate_path })
    }
}

impl ContainerAttrs {
    fn from_derive_input(input: &DeriveInput) -> Result<Self> {
        let mut attrs = Self::default();

        for attr in &input.attrs {
            if attr.path().is_ident("task_output") {
                let args: TaskOutputAttrArgs = attr.parse_args()?;
                attrs.crate_path = args.crate_path;
            }
        }

        Ok(attrs)
    }
}

/// Expand the TaskOutput derive macro.
pub fn expand_task_output(input: DeriveInput) -> Result<TokenStream> {
    let attrs = ContainerAttrs::from_derive_input(&input)?;
    let crate_path = &attrs.crate_path;

    let name = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    let fields = match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) => &fields.named,
            Fields::Unnamed(_) => {
                return Err(syn::Error::new_spanned(
                    &input,
                    "TaskOutput can only be derived for structs with named fields",
                ));
            }
            Fields::Unit => {
                return Err(syn::Error::new_spanned(
                    &input,
                    "TaskOutput cannot be derived for unit structs",
                ));
            }
        },
        Data::Enum(_) => {
            return Err(syn::Error::new_spanned(
                &input,
                "TaskOutput can only be derived for structs, not enums",
            ));
        }
        Data::Union(_) => {
            return Err(syn::Error::new_spanned(
                &input,
                "TaskOutput can only be derived for structs, not unions",
            ));
        }
    };

    let field_entries: Vec<TokenStream> = fields
        .iter()
        .map(|field| {
            let field_name = field.ident.as_ref().unwrap();
            let field_name_str = field_name.to_string();
            let (schema_type, optional) = type_to_schema(&field.ty, crate_path);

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

    Ok(quote! {
        impl #impl_generics #crate_path::TaskOutput for #name #ty_generics #where_clause {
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
fn type_to_schema(ty: &Type, crate_path: &syn::Path) -> (TokenStream, bool) {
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
                            let (inner_schema, _) = type_to_schema(inner_ty, crate_path);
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
                            let (inner_schema, _) = type_to_schema(inner_ty, crate_path);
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
                        // For other types, assume they implement TaskOutput and call their schema
                        // This handles nested structs
                        return (
                            quote! {
                                <#ty as #crate_path::TaskOutput>::output_schema().root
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
            type_to_schema(&type_ref.elem, crate_path)
        }
        _ => {
            // Fallback: treat as any object
            (quote! { #crate_path::SchemaType::AnyObject }, false)
        }
    }
}
