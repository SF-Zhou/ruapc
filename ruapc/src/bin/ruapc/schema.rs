//! Read the JSON POST operations emitted by RuaPC's OpenAPI projection.

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
};

use serde_json::{Map, Value, json};

fn paths(document: &Value) -> Result<&Map<String, Value>, String> {
    if !document["openapi"]
        .as_str()
        .is_some_and(|version| version.starts_with("3."))
    {
        return Err("expected an OpenAPI 3 document".into());
    }
    document["paths"]
        .as_object()
        .ok_or_else(|| "expected an OpenAPI paths object".into())
}

pub(super) fn validate(document: &Value) -> Result<(), String> {
    paths(document).map(|_| ())
}

// Keep control characters out of human-readable service and method names.
pub(super) fn is_method(name: &str) -> bool {
    ruapc::Router::is_valid_method_name(name) && !name.contains(char::is_control)
}

fn methods(document: &Value) -> Result<Vec<&str>, String> {
    let mut names: Vec<_> = paths(document)?
        .iter()
        .filter(|(_, item)| item["post"].is_object())
        .filter_map(|(path, _)| path.strip_prefix('/'))
        .filter(|name| is_method(name))
        .collect();
    names.sort_unstable();
    Ok(names)
}

pub(super) fn services(document: &Value) -> Result<BTreeMap<&str, Vec<&str>>, String> {
    let mut services = BTreeMap::<_, Vec<_>>::new();
    for name in methods(document)? {
        let (service, method) = name.split_once('/').unwrap();
        services.entry(service).or_default().push(method);
    }
    Ok(services)
}

fn unknown_method(method: &str, names: Vec<&str>) -> String {
    let message = format!("unknown RPC method {}", method.escape_debug());
    let Some((service, operation)) = method.split_once('/') else {
        return message;
    };
    // Bound the diagnostic even for a large or untrusted OpenAPI document.
    let mut suggestions = BTreeSet::new();
    for name in names.into_iter().filter(|name| name.len() <= 128) {
        let (s, op) = name.split_once('/').unwrap();
        if !s.eq_ignore_ascii_case(service) && !op.eq_ignore_ascii_case(operation) {
            continue;
        }
        let prefix = method
            .bytes()
            .zip(name.bytes())
            .take_while(|(a, b)| a.eq_ignore_ascii_case(b))
            .count();
        suggestions.insert((Reverse(prefix), name.len().abs_diff(method.len()), name));
        if suggestions.len() > 3 {
            suggestions.pop_last();
        }
    }
    if suggestions.is_empty() {
        format!("{message}. Use the server URL without /Service/method to see registered methods")
    } else {
        let names: Vec<_> = suggestions
            .iter()
            .map(|(_, _, name)| format!("{name:?}"))
            .collect();
        format!("{message}. Did you mean {}?", names.join(", "))
    }
}

pub(super) fn operation<'a>(document: &'a Value, method: &str) -> Result<&'a Value, String> {
    let Some(post) = paths(document)?
        .get(&format!("/{method}"))
        .and_then(|item| item.get("post"))
        .filter(|post| post.is_object())
    else {
        return Err(unknown_method(method, methods(document)?));
    };
    Ok(post)
}

pub(super) fn describe(document: &Value, method: &str) -> Result<Value, String> {
    let post = operation(document, method)?;
    let request = &post["requestBody"]["content"]["application/json"]["schema"];
    let response = &post["responses"]["200"]["content"]["application/json"]["schema"];
    if !request.is_object() || !response.is_object() {
        return Err(format!(
            "missing JSON request or response schema for {method}"
        ));
    }
    let schemas = referenced_schemas(&document["components"]["schemas"], request, response)?;
    Ok(json!({
        "method": method, "request": request, "response": response,
        "components": {"schemas": schemas}
    }))
}

pub(super) fn component_name(reference: &Value) -> Result<String, String> {
    let name = reference
        .as_str()
        .and_then(|s| s.strip_prefix("#/components/schemas/"))
        .filter(|s| !s.contains('/'))
        .ok_or_else(|| format!("unsupported schema reference {reference}"))?;
    // URI fragment decoding precedes JSON Pointer unescaping.
    let name = percent_encoding::percent_decode_str(name)
        .decode_utf8()
        .map_err(|_| format!("invalid schema reference {reference}"))?;
    Ok(name.replace("~1", "/").replace("~0", "~"))
}

// Keep references intact so recursive types stay finite. Only walk schema
// positions in OpenAPI 3.0, since example values may contain literal "$ref" keys.
fn referenced_schemas<'a>(
    definitions: &'a Value,
    request: &'a Value,
    response: &'a Value,
) -> Result<BTreeMap<String, &'a Value>, String> {
    let mut schemas = BTreeMap::new();
    let mut pending = vec![request, response];
    while let Some(schema) = pending.pop() {
        if let Some(reference) = schema.get("$ref") {
            let name = component_name(reference)?;
            if let Entry::Vacant(entry) = schemas.entry(name) {
                let definition = definitions
                    .get(entry.key())
                    .filter(|value| value.is_object())
                    .ok_or_else(|| format!("missing schema for {reference}"))?;
                entry.insert(definition);
                pending.push(definition);
            }
        }
        if let Some(properties) = schema["properties"].as_object() {
            pending.extend(properties.values());
        }
        for key in ["items", "additionalProperties", "not"] {
            pending.extend(schema.get(key));
        }
        for key in ["anyOf", "allOf", "oneOf"] {
            if let Some(variants) = schema[key].as_array() {
                pending.extend(variants);
            }
        }
    }
    Ok(schemas)
}

// Expand the two roots once. Leave nested named types as names so that
// recursive requests and the framework's error types stay readable.
pub(super) fn summary(description: &Value) -> String {
    let root = |key: &str| {
        let schema = &description[key];
        if let Some(reference) = schema.get("$ref")
            && let Ok(name) = component_name(reference)
        {
            brief(&description["components"]["schemas"][name])
        } else {
            brief(schema)
        }
    };
    format!(
        "{}\n  Request   {}\n  Response  {}",
        description["method"].as_str().unwrap_or_default(),
        root("request"),
        root("response")
    )
}

fn brief(schema: &Value) -> String {
    if let Some(reference) = schema.get("$ref")
        && let Ok(name) = component_name(reference)
    {
        return name.escape_debug().to_string();
    }
    let mut label = if let Some(values) = schema["enum"].as_array() {
        values
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join(" | ")
    } else if let Some(fields) = schema["properties"].as_object() {
        let required = schema["required"].as_array();
        let fields = fields
            .iter()
            .map(|(name, field)| {
                let optional = if required.is_some_and(|keys| keys.iter().any(|key| key == name)) {
                    ""
                } else {
                    "?"
                };
                format!("{}{optional}: {}", name.escape_debug(), brief(field))
            })
            .collect::<Vec<_>>();
        format!("{{ {} }}", fields.join(", "))
    } else if schema["additionalProperties"].is_object() {
        format!(
            "{{ [key: string]: {} }}",
            brief(&schema["additionalProperties"])
        )
    } else if let Some(items) = schema.get("items") {
        format!("[{}]", brief(items))
    } else {
        String::new()
    };
    // Schemars flattens enum branches alongside ordinary struct fields.
    for (key, separator) in [("allOf", " & "), ("oneOf", " | "), ("anyOf", " | ")] {
        if let Some(types) = schema[key].as_array() {
            let part = types.iter().map(brief).collect::<Vec<_>>().join(separator);
            if label.is_empty() {
                label = part;
            } else {
                label.push_str(&format!(" & ({part})"));
            }
        }
    }
    if label.is_empty() {
        label = schema["format"]
            .as_str()
            .or_else(|| schema["type"].as_str())
            .unwrap_or("JSON")
            .escape_debug()
            .to_string();
    }
    if schema["nullable"] == true
        && !schema["enum"]
            .as_array()
            .is_some_and(|values| values.contains(&Value::Null))
    {
        label.push_str(" | null");
    }
    label
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summary_shows_both_common_fields_and_flattened_variants() {
        let shape = json!({
            "properties": {"id": {"type": "integer"}}, "required": ["id"],
            "oneOf": [
                {"properties": {"mode": {"enum": ["read"]}}, "required": ["mode"]},
                {"properties": {"mode": {"enum": ["write"]}}, "required": ["mode"]}
            ]
        });
        assert_eq!(
            brief(&shape),
            r#"{ id: integer } & ({ mode: "read" } | { mode: "write" })"#
        );
    }

    #[test]
    fn summary_shows_map_values_and_nullable_enums() {
        let map = json!({"type": "object", "additionalProperties": {
            "enum": ["open", "closed"], "nullable": true
        }});
        assert_eq!(
            brief(&map),
            r#"{ [key: string]: "open" | "closed" | null }"#
        );
        assert_eq!(brief(&json!({"enum":[null], "nullable":true})), "null");
    }

    #[test]
    fn list_only_rpc_posts_and_report_missing_schemas() {
        assert!(validate(&json!({"paths": {}})).is_err());
        assert!(methods(&json!({"openapi": "3.0.0", "paths": []})).is_err());
        let document = json!({"openapi": "3.0.0", "paths": {
            "/Test/get": {"get": {}},
            "/Test/run": {"post": {}},
            "/Control.v1/run": {"post": {}},
            "/Test/a/b": {"post": {}},
            "/Test/a\nb": {"post": {}}
        }});
        assert_eq!(methods(&document).unwrap(), ["Control.v1/run", "Test/run"]);
        assert!(describe(&document, "Test/get").is_err());
        assert!(describe(&document, "Test/run").is_err());
    }

    #[test]
    fn service_listing_sorts_and_matches_exact_names() {
        let doc = json!({"openapi": "3.0.0", "paths": {
            "/User.v1/get": {"post": {}},
            "/User/update": {"post": {}},
            "/User/get": {"post": {}},
            "/MemoryService/read_inline": {"post": {}}
        }});
        let grouped = services(&doc).unwrap();
        assert_eq!(
            grouped.keys().copied().collect::<Vec<_>>(),
            ["MemoryService", "User", "User.v1"]
        );
        assert_eq!(grouped["User"], ["get", "update"]);
        assert_eq!(grouped["User.v1"], ["get"]);
    }

    #[test]
    fn typos_suggest_only_a_few_related_registered_methods() {
        let doc = json!({"openapi": "3.0.0", "paths": {
            "/Users/add": {"post": {}},
            "/Users/create": {"post": {}},
            "/Users/delete": {"post": {}},
            "/Users/update": {"post": {}},
            "/Users/upd\nate": {"post": {}},
            "/Users/updat": {"get": {}},
            "/Other/lookup": {"post": {}}
        }});
        let error = describe(&doc, "Users/updat").unwrap_err();
        assert!(error.contains("Did you mean \"Users/update\""));
        assert_eq!(error.matches("Users/").count(), 4);
        assert!(!error.contains("Other/lookup"));
        assert!(!error.contains('\n'));
        assert!(
            describe(&doc, "Uers/update")
                .unwrap_err()
                .contains("Users/update")
        );
        assert!(
            describe(&doc, "Missing/get")
                .unwrap_err()
                .contains("server URL")
        );
    }

    #[test]
    fn collect_only_reachable_definitions_once_even_for_recursive_types() {
        let request = json!({"type": "string"});
        let node = json!({"$ref": "#/components/schemas/Node"});
        let response = json!({"oneOf": [{"properties": {"Ok": node}}]});
        let mut definitions = json!({
            "Node": {
                "properties": {"children": {"items": {"$ref": "#/components/schemas/Node~1Child%20Item"}}},
                "example": {"$ref": "literal"}
            },
            "Node/Child Item": {"allOf": [node]},
            "Unrelated": {}
        });
        let found = referenced_schemas(&definitions, &request, &response).unwrap();
        assert_eq!(found.len(), 2);
        assert_eq!(found["Node"], &definitions["Node"]);
        assert_eq!(found["Node/Child Item"], &definitions["Node/Child Item"]);
        definitions["Node/Child Item"] = Value::Null;
        assert!(referenced_schemas(&definitions, &request, &response).is_err());
    }
}
