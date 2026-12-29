//! Build an editable request from an OpenAPI operation. No network access.

use serde_json::{Map, Number, Value, json};

use super::schema::{component_name, operation};

pub(super) fn request(document: &Value, method: &str) -> Result<Value, String> {
    let post = operation(document, method)?;
    let media = &post["requestBody"]["content"]["application/json"];
    let mut builder = Builder {
        definitions: &document["components"]["schemas"],
        nodes: 512,
        bytes: 1 << 20,
    };
    if let Some(value) = media.get("example") {
        return builder.literal(value);
    }
    builder.build(&media["schema"], 0).map_err(|err| {
        format!("cannot build an example for {method}: {err}. Inspect the schema with --schema")
    })
}

// Even a small document can expand exponentially through shared references.
// Charge copied literal values and property names as well as generated nodes.
struct Builder<'a> {
    definitions: &'a Value,
    nodes: usize,
    bytes: usize,
}

impl Builder<'_> {
    fn charge(&mut self, bytes: usize) -> Result<(), String> {
        self.bytes = self
            .bytes
            .checked_sub(bytes)
            .ok_or("example is too large")?;
        Ok(())
    }

    fn literal(&mut self, value: &Value) -> Result<Value, String> {
        self.charge(value.to_string().len())?;
        Ok(value.clone())
    }

    fn build(&mut self, schema: &Value, depth: usize) -> Result<Value, String> {
        if depth > 32 {
            return Err("recursive or deeply nested request".into());
        }
        self.nodes = self.nodes.checked_sub(1).ok_or("too many example fields")?;
        if let Some(value) = schema
            .get("example")
            .or_else(|| schema.get("default"))
            .or_else(|| schema["enum"].get(0))
        {
            return self.literal(value);
        }
        if let Some(reference) = schema.get("$ref") {
            self.charge(reference.as_str().map_or(0, str::len))?;
            let name = component_name(reference)?;
            let target = self
                .definitions
                .get(&name)
                .ok_or_else(|| format!("missing schema for {reference}"))?;
            return self.build(target, depth + 1);
        }
        // A flattened enum contributes a union alongside the outer struct's
        // properties. Keep both sets of required fields in the same object.
        let branch = match (
            schema["oneOf"].get(0),
            schema["anyOf"].get(0),
            schema["allOf"].as_array(),
        ) {
            (None, None, None) => None,
            (Some(first), None, None) | (None, Some(first), None) => Some(first),
            (None, None, Some(types)) if types.len() == 1 => types.first(),
            _ => return Err("combined constraints require an explicit example".into()),
        };
        let is_object = schema["type"] == "object" || schema["properties"].is_object();
        let mut object = Map::new();
        if let Some(branch) = branch {
            let value = self.build(branch, depth + 1)?;
            if !is_object {
                return Ok(value);
            }
            let Value::Object(fields) = value else {
                return Err("cannot flatten a non-object into request fields".into());
            };
            object = fields;
        }
        if is_object {
            if let Some(required) = schema["required"].as_array() {
                for key in required {
                    let key = key.as_str().ok_or("invalid required field")?;
                    if object.contains_key(key) {
                        return Err(format!("conflicting flattened field {key:?}"));
                    }
                    let field = schema["properties"]
                        .get(key)
                        .ok_or_else(|| format!("missing schema for field {key:?}"))?;
                    self.charge(key.len())?;
                    object.insert(key.to_owned(), self.build(field, depth + 1)?);
                }
            }
            return Ok(Value::Object(object));
        }
        match schema["type"].as_str() {
            Some("array") => {
                let count = schema["minItems"].as_u64().unwrap_or(0);
                if count > self.nodes as u64 {
                    return Err("too many required array elements".into());
                }
                let mut items = Vec::new();
                for _ in 0..count {
                    items.push(self.build(&schema["items"], depth + 1)?);
                }
                Ok(Value::Array(items))
            }
            Some("integer" | "number") => number(schema),
            Some("boolean") => Ok(Value::Bool(false)),
            Some("string") => self.string(schema),
            Some("null") => Ok(Value::Null),
            _ if schema["nullable"] == true || schema.as_object().is_some_and(annotations_only) => {
                Ok(Value::Null)
            }
            _ => Err("no request type or example".into()),
        }
    }

    fn string(&mut self, schema: &Value) -> Result<Value, String> {
        let min = schema["minLength"].as_u64().unwrap_or(0);
        let max = schema["maxLength"].as_u64().unwrap_or(u64::MAX);
        if min > max {
            return Err("minLength exceeds maxLength".into());
        }
        let placeholder = "string";
        let len = (placeholder.len() as u64).clamp(min, max);
        let len = usize::try_from(len).map_err(|_| "example is too large")?;
        self.charge(len)?;
        Ok(Value::String(if len == placeholder.len() {
            placeholder.into()
        } else {
            "x".repeat(len)
        }))
    }
}

// A documented serde_json::Value still allows any JSON.
fn annotations_only(fields: &Map<String, Value>) -> bool {
    fields.keys().all(|key| {
        matches!(
            key.as_str(),
            "title" | "description" | "deprecated" | "readOnly" | "writeOnly"
        )
    })
}

// Prefer zero, then the nearest included endpoint or an interior value.
fn number(schema: &Value) -> Result<Value, String> {
    let min = schema["minimum"].as_f64().unwrap_or(f64::NEG_INFINITY);
    let max = schema["maximum"].as_f64().unwrap_or(f64::INFINITY);
    let open_min = schema["exclusiveMinimum"] == true;
    let open_max = schema["exclusiveMaximum"] == true;
    let empty = "no representable value within numeric bounds";

    // Preserve exact integer tokens above 2^53. OpenAPI can also spell
    // integer bounds as 1.0 or constrain integers with fractional bounds.
    let lower = schema["minimum"].as_number().and_then(Number::as_i128);
    let upper = schema["maximum"].as_number().and_then(Number::as_i128);
    if schema["type"] == "integer" || (min == max && lower.is_some() && upper.is_some()) {
        let first = lower
            .unwrap_or(min.ceil() as i128)
            .saturating_add(i128::from(open_min && min.fract() == 0.0));
        let last = upper
            .unwrap_or(max.floor() as i128)
            .saturating_sub(i128::from(open_max && max.fract() == 0.0));
        if first > last {
            return Err(empty.into());
        }
        return Number::from_i128(0_i128.clamp(first, last))
            .map(Value::Number)
            .ok_or_else(|| empty.into());
    }

    let contains =
        |n: f64| (n > min || (!open_min && n == min)) && (n < max || (!open_max && n == max));
    if contains(0.0) {
        return Ok(json!(0));
    }
    if min.is_finite() && contains(min) && (min > 0.0 || open_max) {
        return Ok(schema["minimum"].clone());
    }
    if max.is_finite() && contains(max) {
        return Ok(schema["maximum"].clone());
    }
    let candidate = if !max.is_finite() {
        (min + 1.0).max(min.next_up())
    } else if !min.is_finite() {
        (max - 1.0).min(max.next_down())
    } else {
        min.midpoint(max)
    };
    Number::from_f64(candidate)
        .filter(|_| contains(candidate))
        .map(Value::Number)
        .ok_or_else(|| empty.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document(request: Value) -> Value {
        json!({
            "openapi":"3.0.0",
            "paths":{"/Svc/run":{"post":{"requestBody":{"content":{
                "application/json":{"schema":request}
            }}}}}
        })
    }

    #[test]
    fn examples_follow_local_references_and_omit_optional_fields() {
        let mut doc = document(json!({"$ref":"#/components/schemas/Node"}));
        doc["components"]["schemas"]["Node"] = json!({
            "required":["id","name","tags","mode","metadata"],
            "properties":{
                "id":{"example":42,"default":1},
                "name":{"default":"Alice"},
                "tags":{"type":"array","minItems":2,"items":{"enum":["a","b"]}},
                "mode":{"oneOf":[{"type":"boolean"},{"type":"null"}]},
                "metadata":{"description":"Extra properties"},
                "next":{"$ref":"#/components/schemas/Node"}
            }
        });
        assert_eq!(
            request(&doc, "Svc/run").unwrap(),
            json!({"id":42,"name":"Alice","tags":["a","a"],"mode":false,"metadata":null})
        );
        doc["paths"]["/Svc/run"]["post"]["requestBody"]["content"]["application/json"]["example"] =
            json!({"id":100});
        assert_eq!(request(&doc, "Svc/run").unwrap(), json!({"id":100}));
    }

    #[test]
    fn flattened_variants_keep_the_outer_fields_and_reject_conflicts() {
        for keyword in ["oneOf", "anyOf"] {
            let mut schema = json!({
                "type":"object", "required":["id"], "properties":{"id":{"example":42}},
                (keyword): [{"required":["mode"],"properties":{"mode":{"enum":["read"]}}}]
            });
            let build = |schema: &Value| request(&document(schema.clone()), "Svc/run");
            assert_eq!(build(&schema).unwrap(), json!({"id":42,"mode":"read"}));
            schema[keyword][0] = json!({"example":{"id":17}});
            assert!(build(&schema).unwrap_err().contains("conflicting"));
            schema[keyword][0] = json!({"type":"string"});
            assert!(build(&schema).unwrap_err().contains("non-object"));
        }
    }

    #[test]
    fn strings_respect_char_and_length_constraints_within_the_example_budget() {
        let build = |min, max| {
            request(
                &document(json!({
                    "type":"string", "minLength":min, "maxLength":max
                })),
                "Svc/run",
            )
        };
        assert_eq!(build(1, 1).unwrap(), "x");
        assert_eq!(build(0, 0).unwrap(), "");
        assert_eq!(build(8, 10).unwrap(), "xxxxxxxx");
        assert!(build(2, 1).is_err());
        assert!(build(u64::MAX, u64::MAX).unwrap_err().contains("too large"));
    }

    #[test]
    fn stop_on_cycles_unresolved_references_and_oversized_arrays() {
        let reference = json!({"$ref":"#/components/schemas/Node"});
        let mut doc = document(reference.clone());
        assert!(request(&doc, "Svc/run").is_err());
        doc["components"]["schemas"]["Node"] = reference;
        assert!(request(&doc, "Svc/run").unwrap_err().contains("recursive"));
        let huge = document(json!({"type":"array","minItems":u64::MAX,"items":{"type":"null"}}));
        assert!(request(&huge, "Svc/run").is_err());
    }

    #[test]
    fn numeric_placeholders_respect_simple_bounds() {
        assert_eq!(number(&json!({"type":"integer","minimum":1.0})).unwrap(), 1);
        assert_eq!(number(&json!({"type":"integer","maximum":-1})).unwrap(), -1);
        assert_eq!(
            number(&json!({"type":"number","minimum":0.5})).unwrap(),
            0.5
        );
        assert_eq!(
            number(&json!({"type":"integer","minimum":0,"exclusiveMinimum":true})).unwrap(),
            1
        );
    }

    #[test]
    fn fractional_examples_stay_inside_both_bounds() {
        for (min, max) in [(0.1, 0.2), (-0.2, -0.1), (0.0, 0.01)] {
            for (open_min, open_max) in [(true, true), (true, false), (false, true)] {
                let schema = json!({
                    "type":"number", "minimum":min, "maximum":max,
                    "exclusiveMinimum":open_min, "exclusiveMaximum":open_max
                });
                let value = number(&schema).unwrap();
                let n: f64 = serde_json::from_str(&value.to_string()).unwrap();
                assert!(if open_min { n > min } else { n >= min });
                assert!(if open_max { n < max } else { n <= max });
            }
        }
        assert_eq!(
            number(&json!({"type":"number","minimum":0.5,"maximum":0.5})).unwrap(),
            0.5
        );
    }

    #[test]
    fn integer_examples_round_inward_and_preserve_large_integer_tokens() {
        for (min, max, expected) in [(1.2, 2.1, 2), (-2.1, -1.2, -2)] {
            let schema = json!({
                "type":"integer", "minimum":min, "maximum":max,
                "exclusiveMinimum":true, "exclusiveMaximum":true
            });
            assert_eq!(number(&schema).unwrap(), expected);
        }
        let schema = json!({
            "type":"integer", "minimum":u64::MAX-1, "exclusiveMinimum":true,
            "maximum":u64::MAX
        });
        assert_eq!(number(&schema).unwrap(), u64::MAX);
    }

    #[test]
    fn impossible_numeric_bounds_require_an_explicit_example() {
        for schema in [
            json!({"type":"number","minimum":0.2,"maximum":0.1}),
            json!({"type":"number","minimum":0.5,"maximum":0.5,"exclusiveMaximum":true}),
            json!({"type":"integer","minimum":1.2,"maximum":1.8}),
            json!({"type":"integer","minimum":1.0,"exclusiveMinimum":true,"maximum":1.9}),
            json!({"type":"integer","minimum":u64::MAX,"exclusiveMinimum":true}),
        ] {
            assert!(
                request(&document(schema), "Svc/run")
                    .unwrap_err()
                    .contains("numeric bounds")
            );
        }
    }
}
