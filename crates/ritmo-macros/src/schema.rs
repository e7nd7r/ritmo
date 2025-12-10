//! Schema DSL parsing for the `#[task]` macro.
//!
//! This module parses the `output_schema` attribute DSL and generates
//! code to construct `OutputSchema` at runtime.
//!
//! # Grammar
//!
//! ```text
//! schema     = "{" field_list "}"
//! field_list = field ("," field)* ","?
//! field      = ident "?"? ":" type
//! type       = "string" | "number" | "boolean" | "null"
//!            | "object" | "array"           // untyped
//!            | "[" type "]"                 // typed array
//!            | "{" field_list "}"           // nested object
//! ```

use proc_macro2::TokenStream;
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::{braced, bracketed, Ident, Token};

/// A parsed schema (the root object with fields).
#[derive(Debug, Clone)]
pub struct Schema {
    pub fields: Vec<SchemaFieldDef>,
}

/// A parsed field definition.
#[derive(Debug, Clone)]
pub struct SchemaFieldDef {
    pub name: Ident,
    pub optional: bool,
    pub field_type: SchemaTypeDef,
}

/// A parsed schema type.
#[derive(Debug, Clone)]
pub enum SchemaTypeDef {
    /// `string`
    String,
    /// `number`
    Number,
    /// `boolean`
    Boolean,
    /// `null`
    Null,
    /// `object` (any object)
    AnyObject,
    /// `array` (any array)
    AnyArray,
    /// `[T]` - typed array
    Array(Box<SchemaTypeDef>),
    /// `{ field: type, ... }` - nested object
    Object(Vec<SchemaFieldDef>),
}

impl Parse for Schema {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let content;
        braced!(content in input);
        let fields = parse_field_list(&content)?;
        Ok(Schema { fields })
    }
}

fn parse_field_list(input: ParseStream) -> syn::Result<Vec<SchemaFieldDef>> {
    let mut fields = Vec::new();

    while !input.is_empty() {
        fields.push(parse_field(input)?);

        // Consume optional trailing comma
        if input.peek(Token![,]) {
            let _: Token![,] = input.parse()?;
        }
    }

    Ok(fields)
}

fn parse_field(input: ParseStream) -> syn::Result<SchemaFieldDef> {
    let name: Ident = input.parse()?;

    // Check for optional marker (?)
    let optional = if input.peek(Token![?]) {
        let _: Token![?] = input.parse()?;
        true
    } else {
        false
    };

    let _: Token![:] = input.parse()?;
    let field_type = parse_type(input)?;

    Ok(SchemaFieldDef {
        name,
        optional,
        field_type,
    })
}

fn parse_type(input: ParseStream) -> syn::Result<SchemaTypeDef> {
    // Check for array: [T]
    if input.peek(syn::token::Bracket) {
        let content;
        bracketed!(content in input);
        let inner = parse_type(&content)?;
        return Ok(SchemaTypeDef::Array(Box::new(inner)));
    }

    // Check for nested object: { field: type, ... }
    if input.peek(syn::token::Brace) {
        let content;
        braced!(content in input);
        let fields = parse_field_list(&content)?;
        return Ok(SchemaTypeDef::Object(fields));
    }

    // Otherwise it's a primitive type identifier
    let ident: Ident = input.parse()?;
    match ident.to_string().as_str() {
        "string" => Ok(SchemaTypeDef::String),
        "number" => Ok(SchemaTypeDef::Number),
        "boolean" => Ok(SchemaTypeDef::Boolean),
        "null" => Ok(SchemaTypeDef::Null),
        "object" => Ok(SchemaTypeDef::AnyObject),
        "array" => Ok(SchemaTypeDef::AnyArray),
        other => Err(syn::Error::new_spanned(
            ident,
            format!(
                "unknown type `{}`, expected: string, number, boolean, null, object, array, [T], or {{...}}",
                other
            ),
        )),
    }
}

impl Schema {
    /// Generate tokens to construct an `OutputSchema` at runtime.
    pub fn generate_tokens(&self) -> TokenStream {
        let fields_tokens = generate_object_fields(&self.fields);

        quote! {
            || {
                use std::collections::BTreeMap;
                use pergamini_orchestrator::{OutputSchema, SchemaType, SchemaField};

                let mut fields: BTreeMap<String, SchemaField> = BTreeMap::new();
                #fields_tokens
                Some(OutputSchema::new(SchemaType::Object(fields)))
            }
        }
    }
}

fn generate_object_fields(fields: &[SchemaFieldDef]) -> TokenStream {
    let field_insertions: Vec<TokenStream> = fields
        .iter()
        .map(|f| {
            let name = f.name.to_string();
            let optional = f.optional;
            let type_tokens = generate_type_tokens(&f.field_type);

            quote! {
                fields.insert(
                    #name.to_string(),
                    SchemaField {
                        schema_type: #type_tokens,
                        optional: #optional,
                    },
                );
            }
        })
        .collect();

    quote! { #(#field_insertions)* }
}

fn generate_type_tokens(typ: &SchemaTypeDef) -> TokenStream {
    match typ {
        SchemaTypeDef::String => quote! { SchemaType::String },
        SchemaTypeDef::Number => quote! { SchemaType::Number },
        SchemaTypeDef::Boolean => quote! { SchemaType::Boolean },
        SchemaTypeDef::Null => quote! { SchemaType::Null },
        SchemaTypeDef::AnyObject => quote! { SchemaType::AnyObject },
        SchemaTypeDef::AnyArray => quote! { SchemaType::AnyArray },
        SchemaTypeDef::Array(inner) => {
            let inner_tokens = generate_type_tokens(inner);
            quote! { SchemaType::Array(Box::new(#inner_tokens)) }
        }
        SchemaTypeDef::Object(fields) => {
            let field_insertions: Vec<TokenStream> = fields
                .iter()
                .map(|f| {
                    let name = f.name.to_string();
                    let optional = f.optional;
                    let type_tokens = generate_type_tokens(&f.field_type);

                    quote! {
                        nested_fields.insert(
                            #name.to_string(),
                            SchemaField {
                                schema_type: #type_tokens,
                                optional: #optional,
                            },
                        );
                    }
                })
                .collect();

            quote! {
                {
                    let mut nested_fields: BTreeMap<String, SchemaField> = BTreeMap::new();
                    #(#field_insertions)*
                    SchemaType::Object(nested_fields)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_simple_schema() {
        let tokens: TokenStream = quote! {
            {
                name: string,
                count: number,
            }
        };

        let schema: Schema = syn::parse2(tokens).unwrap();
        assert_eq!(schema.fields.len(), 2);
        assert_eq!(schema.fields[0].name.to_string(), "name");
        assert!(!schema.fields[0].optional);
        assert!(matches!(schema.fields[0].field_type, SchemaTypeDef::String));
        assert_eq!(schema.fields[1].name.to_string(), "count");
        assert!(matches!(schema.fields[1].field_type, SchemaTypeDef::Number));
    }

    #[test]
    fn test_parse_optional_field() {
        let tokens: TokenStream = quote! {
            {
                required: string,
                optional?: number,
            }
        };

        let schema: Schema = syn::parse2(tokens).unwrap();
        assert!(!schema.fields[0].optional);
        assert!(schema.fields[1].optional);
    }

    #[test]
    fn test_parse_array_type() {
        let tokens: TokenStream = quote! {
            {
                tags: [string],
                counts: [number],
            }
        };

        let schema: Schema = syn::parse2(tokens).unwrap();
        assert!(matches!(
            &schema.fields[0].field_type,
            SchemaTypeDef::Array(inner) if matches!(**inner, SchemaTypeDef::String)
        ));
    }

    #[test]
    fn test_parse_nested_object() {
        let tokens: TokenStream = quote! {
            {
                metadata: {
                    created_by: string,
                    version: number,
                },
            }
        };

        let schema: Schema = syn::parse2(tokens).unwrap();
        if let SchemaTypeDef::Object(fields) = &schema.fields[0].field_type {
            assert_eq!(fields.len(), 2);
            assert_eq!(fields[0].name.to_string(), "created_by");
            assert_eq!(fields[1].name.to_string(), "version");
        } else {
            panic!("Expected Object type");
        }
    }

    #[test]
    fn test_parse_array_of_objects() {
        let tokens: TokenStream = quote! {
            {
                items: [{
                    id: string,
                    value: number,
                }],
            }
        };

        let schema: Schema = syn::parse2(tokens).unwrap();
        if let SchemaTypeDef::Array(inner) = &schema.fields[0].field_type {
            assert!(matches!(**inner, SchemaTypeDef::Object(_)));
        } else {
            panic!("Expected Array type");
        }
    }

    #[test]
    fn test_parse_all_primitives() {
        let tokens: TokenStream = quote! {
            {
                s: string,
                n: number,
                b: boolean,
                null_field: null,
                any_obj: object,
                any_arr: array,
            }
        };

        let schema: Schema = syn::parse2(tokens).unwrap();
        assert_eq!(schema.fields.len(), 6);
        assert!(matches!(schema.fields[0].field_type, SchemaTypeDef::String));
        assert!(matches!(schema.fields[1].field_type, SchemaTypeDef::Number));
        assert!(matches!(
            schema.fields[2].field_type,
            SchemaTypeDef::Boolean
        ));
        assert!(matches!(schema.fields[3].field_type, SchemaTypeDef::Null));
        assert!(matches!(
            schema.fields[4].field_type,
            SchemaTypeDef::AnyObject
        ));
        assert!(matches!(
            schema.fields[5].field_type,
            SchemaTypeDef::AnyArray
        ));
    }

    #[test]
    fn test_parse_complex_schema() {
        let tokens: TokenStream = quote! {
            {
                db_url: string,
                port: number,
                enabled: boolean,
                tags: [string],
                metadata: {
                    created_by: string,
                    version: number,
                },
                replicas: [{
                    host: string,
                    port: number,
                }],
                config?: object,
            }
        };

        let schema: Schema = syn::parse2(tokens).unwrap();
        assert_eq!(schema.fields.len(), 7);
    }

    #[test]
    fn test_unknown_type_error() {
        let tokens: TokenStream = quote! {
            {
                field: unknown_type,
            }
        };

        let result: syn::Result<Schema> = syn::parse2(tokens);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("unknown type"));
    }
}
