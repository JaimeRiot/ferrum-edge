use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonMismatch {
    pub path: String,
    pub detail: String,
}

/// Recursively compares expected (NestJS) JSON vs actual (Ferrum Rust) JSON
/// for Shadow mode contract parity verification.
pub fn diff_json(expected: &Value, actual: &Value) -> Vec<JsonMismatch> {
    let mut mismatches = Vec::new();
    diff_recursive(expected, actual, "$", &mut mismatches);
    mismatches
}

fn diff_recursive(expected: &Value, actual: &Value, path: &str, out: &mut Vec<JsonMismatch>) {
    match (expected, actual) {
        (Value::Null, Value::Null) => {}
        (Value::Bool(a), Value::Bool(b)) if a == b => {}
        (Value::Number(a), Value::Number(b)) if numbers_equal(a, b) => {}
        (Value::String(a), Value::String(b)) if a == b => {}
        (Value::Array(a), Value::Array(b)) => {
            if a.len() != b.len() {
                out.push(JsonMismatch {
                    path: path.to_string(),
                    detail: format!(
                        "array length mismatch: expected {}, got {}",
                        a.len(),
                        b.len()
                    ),
                });
                return;
            }
            for (idx, (ea, eb)) in a.iter().zip(b.iter()).enumerate() {
                diff_recursive(ea, eb, &format!("{path}[{idx}]"), out);
            }
        }
        (Value::Object(a), Value::Object(b)) => {
            for (k, va) in a {
                match b.get(k) {
                    Some(vb) => diff_recursive(va, vb, &format!("{path}.{k}"), out),
                    None => out.push(JsonMismatch {
                        path: format!("{path}.{k}"),
                        detail: "missing key in compiled response".to_string(),
                    }),
                }
            }
            for k in b.keys() {
                if !a.contains_key(k) {
                    out.push(JsonMismatch {
                        path: format!("{path}.{k}"),
                        detail: "unexpected extra key in compiled response".to_string(),
                    });
                }
            }
        }
        _ => {
            out.push(JsonMismatch {
                path: path.to_string(),
                detail: format!("value mismatch: expected {expected}, got {actual}"),
            });
        }
    }
}

fn numbers_equal(a: &serde_json::Number, b: &serde_json::Number) -> bool {
    if a == b {
        return true;
    }
    match (a.as_f64(), b.as_f64()) {
        (Some(fa), Some(fb)) => (fa - fb).abs() < 1e-9,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn detects_exact_mismatch_path() {
        let a = json!({ "items": [{ "id": 1, "total": 10.0 }] });
        let b = json!({ "items": [{ "id": 1, "total": "10.0" }] });
        let diffs = diff_json(&a, &b);
        assert_eq!(diffs.len(), 1);
        assert_eq!(diffs[0].path, "$.items[0].total");
    }
}
