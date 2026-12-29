//! Schema generation and OpenAPI projection, separate from runtime dispatch.

use indexmap::IndexMap;
use openapiv3::{
    Components, MediaType, OpenAPI, Operation, Paths, ReferenceOr, RequestBody, Response,
    Responses, StatusCode,
};
use schemars::{
    JsonSchema, Schema, SchemaGenerator,
    transform::{AddNullable, ReplaceConstValue, Transform},
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Mutex};

/// JSON schema information for a service method.
///
/// Contains the request and response schemas exposed through the method
/// directory and OpenAPI generation.
#[derive(Debug, Serialize, Deserialize, JsonSchema, Clone)]
pub struct MethodSchema {
    /// JSON schema for the request type.
    pub request_schema: Schema,
    /// JSON schema for the response type.
    pub response_schema: Schema,
}

/// The declared result of a generated method, including type aliases.
pub trait RpcResult: JsonSchema {
    /// Error returned by the application handler.
    type Error: JsonSchema;
}

impl<T: JsonSchema, E: JsonSchema> RpcResult for Result<T, E> {
    type Error = E;
}

/// Generates method schemas and their referenced definitions.
///
/// Register schemas while constructing a method directory, then pass its
/// entries to [`build`](Self::build). The registry owns the referenced
/// definitions; callers own method names.
pub struct SchemaRegistry {
    // Generators contain Send-only transform callbacks. The mutex makes a
    // registered directory shareable; registration itself has exclusive access.
    generator: Mutex<SchemaGenerator>,
}

impl Default for SchemaRegistry {
    fn default() -> Self {
        Self {
            generator: Mutex::new(SchemaGenerator::new(
                schemars::generate::SchemaSettings::openapi3(),
            )),
        }
    }
}

impl SchemaRegistry {
    /// Generates schemas for a method's request and declared response.
    /// Include any `Result` envelope in `Rsp`.
    pub fn register<Req: JsonSchema, Rsp: JsonSchema>(&mut self) -> MethodSchema {
        let generator = self.generator.get_mut().unwrap();
        MethodSchema {
            request_schema: generator.subschema_for::<Req>(),
            response_schema: generator.subschema_for::<Rsp>(),
        }
    }

    /// Includes framework failures in a generated method's HTTP 200 response.
    /// `F` is the error type sent when the framework rejects a call.
    pub fn register_rpc<Req: JsonSchema, Rsp: RpcResult, F: JsonSchema>(&mut self) -> MethodSchema {
        let mut method = self.register::<Req, Rsp>();
        if Rsp::Error::schema_id() != F::schema_id() {
            // A custom error can accept the same JSON as F. Both alternatives
            // may match, and only the declared result may carry an Ok value.
            let error = self.generator.get_mut().unwrap().subschema_for::<F>();
            method.response_schema = schemars::json_schema!({
                "anyOf": [
                    method.response_schema,
                    {
                        "type": "object",
                        "properties": { "Err": error },
                        "required": ["Err"],
                        "additionalProperties": false
                    }
                ]
            });
        }
        method
    }

    /// Builds an OpenAPI 3.0 document for the supplied methods.
    ///
    /// Each name is a wire name such as `Service/method`. Callers must supply
    /// only methods whose schemas were registered with this registry.
    /// Building snapshots the definitions without consuming them, so
    /// repeated builds preserve references and produce the same document.
    ///
    /// Returns an error if a generated schema cannot be converted to an OpenAPI
    /// type.
    pub fn build<'a>(
        &self,
        methods: impl Iterator<Item = (&'a str, &'a MethodSchema)>,
    ) -> serde_json::Result<OpenAPI> {
        let mut paths = BTreeMap::new();
        for (name, schema) in methods {
            let operation = Operation {
                operation_id: Some(format!("/{name}")),
                request_body: Some(ReferenceOr::Item(RequestBody {
                    content: json_content(&schema.request_schema)?,
                    required: true,
                    ..Default::default()
                })),
                responses: Responses {
                    responses: IndexMap::from([(
                        StatusCode::Code(200),
                        ReferenceOr::Item(Response {
                            content: json_content(&schema.response_schema)?,
                            ..Default::default()
                        }),
                    )]),
                    ..Default::default()
                },
                ..Default::default()
            };

            let path_item = openapiv3::PathItem {
                post: Some(operation),
                ..Default::default()
            };

            paths.insert(format!("/{name}"), ReferenceOr::Item(path_item));
        }

        let definitions = {
            let generator = self.generator.lock().unwrap();
            let mut snapshot = generator.clone();
            snapshot.take_definitions(true)
        };
        let schemas = definitions
            .into_iter()
            .map(|(name, schema)| Ok((name, serde_json::from_value(schema)?)))
            .collect::<serde_json::Result<IndexMap<_, _>>>()?;

        Ok(OpenAPI {
            openapi: "3.0.0".to_string(),
            components: Some(Components {
                schemas,
                ..Default::default()
            }),
            paths: Paths {
                paths: paths.into_iter().collect(),
                ..Default::default()
            },
            ..Default::default()
        })
    }
}

fn json_content(schema: &Schema) -> serde_json::Result<IndexMap<String, MediaType>> {
    // Inline schemas bypass take_definitions(true). Convert nullable types
    // and the resulting null constants without applying ReplacePrefixItems,
    // which would give tuples an array of items unsupported by OpenAPI 3.0.
    let mut schema = schema.clone();
    AddNullable::default().transform(&mut schema);
    ReplaceConstValue::default().transform(&mut schema);
    Ok(IndexMap::from([(
        "application/json".into(),
        MediaType {
            schema: Some(serde_json::from_value(schema.to_value())?),
            ..Default::default()
        },
    )]))
}
