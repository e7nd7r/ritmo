//! Implementation of the `#[derive(FromDeps)]` macro.
//!
//! This macro generates `AsRef<T>` implementations for each field in a struct,
//! enabling automatic extraction of dependencies via `Dep<T>` in task functions.

use proc_macro2::TokenStream;
use quote::quote;
use syn::{Data, DeriveInput, Fields};

/// Expand the `#[derive(FromDeps)]` macro.
///
/// Generates `AsRef<FieldType>` implementation for each named field in the struct.
pub fn expand_from_deps(input: DeriveInput) -> syn::Result<TokenStream> {
    let struct_name = &input.ident;
    let generics = &input.generics;
    let (impl_generics, ty_generics, where_clause) = generics.split_for_impl();

    // Only support structs with named fields
    let fields = match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) => &fields.named,
            Fields::Unnamed(_) => {
                return Err(syn::Error::new_spanned(
                    &input.ident,
                    "FromDeps can only be derived for structs with named fields",
                ));
            }
            Fields::Unit => {
                return Err(syn::Error::new_spanned(
                    &input.ident,
                    "FromDeps cannot be derived for unit structs",
                ));
            }
        },
        Data::Enum(_) => {
            return Err(syn::Error::new_spanned(
                &input.ident,
                "FromDeps can only be derived for structs, not enums",
            ));
        }
        Data::Union(_) => {
            return Err(syn::Error::new_spanned(
                &input.ident,
                "FromDeps can only be derived for structs, not unions",
            ));
        }
    };

    // Generate AsRef<T> impl for each field
    let impls = fields.iter().map(|field| {
        let field_name = field.ident.as_ref().unwrap();
        let field_type = &field.ty;

        quote! {
            impl #impl_generics AsRef<#field_type> for #struct_name #ty_generics #where_clause {
                fn as_ref(&self) -> &#field_type {
                    &self.#field_name
                }
            }
        }
    });

    Ok(quote! {
        #(#impls)*
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use syn::parse_quote;

    #[test]
    fn test_expand_from_deps_named_fields() {
        let input: DeriveInput = parse_quote! {
            struct MyState {
                db: DbPool,
                cloud: CloudProvider,
            }
        };

        let result = expand_from_deps(input).unwrap();
        let result_str = result.to_string();

        // Should generate AsRef for both fields
        assert!(result_str.contains("impl AsRef < DbPool >"));
        assert!(result_str.contains("impl AsRef < CloudProvider >"));
        assert!(result_str.contains("& self . db"));
        assert!(result_str.contains("& self . cloud"));
    }

    #[test]
    fn test_expand_from_deps_with_generics() {
        let input: DeriveInput = parse_quote! {
            struct MyState<T> {
                value: T,
            }
        };

        let result = expand_from_deps(input).unwrap();
        let result_str = result.to_string();

        // Should include generic parameters
        assert!(result_str.contains("impl < T >"));
        assert!(result_str.contains("AsRef < T >"));
    }

    #[test]
    fn test_expand_from_deps_rejects_tuple_struct() {
        let input: DeriveInput = parse_quote! {
            struct MyState(DbPool, CloudProvider);
        };

        let result = expand_from_deps(input);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("named fields"));
    }

    #[test]
    fn test_expand_from_deps_rejects_unit_struct() {
        let input: DeriveInput = parse_quote! {
            struct MyState;
        };

        let result = expand_from_deps(input);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("unit structs"));
    }

    #[test]
    fn test_expand_from_deps_rejects_enum() {
        let input: DeriveInput = parse_quote! {
            enum MyState {
                A,
                B,
            }
        };

        let result = expand_from_deps(input);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("not enums"));
    }

    #[test]
    fn test_expand_from_deps_single_field() {
        let input: DeriveInput = parse_quote! {
            struct SingleField {
                only: OnlyType,
            }
        };

        let result = expand_from_deps(input).unwrap();
        let result_str = result.to_string();

        assert!(result_str.contains("impl AsRef < OnlyType >"));
        assert!(result_str.contains("& self . only"));
    }

    #[test]
    fn test_expand_from_deps_empty_struct() {
        let input: DeriveInput = parse_quote! {
            struct EmptyState {}
        };

        // Empty struct with named fields should work but generate no impls
        let result = expand_from_deps(input).unwrap();
        assert!(result.is_empty());
    }
}
