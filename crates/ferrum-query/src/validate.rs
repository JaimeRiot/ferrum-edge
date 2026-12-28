use std::collections::HashMap;

use chrono::{DateTime, NaiveDate};
use ferrum_core::{FerrumError, FieldRule, FieldType, ValidationIr};
use regex::Regex;
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, Default)]
pub struct ValidatedInputs {
    pub params: HashMap<String, TypedInput>,
    pub query: HashMap<String, TypedInput>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum TypedInput {
    String(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    Uuid(Uuid),
    IsoDate(String),
}

impl TypedInput {
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(n) => Some(*n),
            Self::Float(f) => Some(*f as i64),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CompiledValidation {
    pub ir: ValidationIr,
    patterns: HashMap<String, Regex>,
}

impl CompiledValidation {
    /// Precompiles all regex constraints in `ValidationIr` once at manifest load.
    pub fn compile(ir: ValidationIr) -> Self {
        let mut patterns = HashMap::new();
        for rule in ir.params.iter().chain(ir.query.iter()) {
            if let Some(pat) = &rule.pattern {
                if !patterns.contains_key(pat) {
                    if let Ok(re) = Regex::new(pat) {
                        patterns.insert(pat.clone(), re);
                    }
                }
            }
        }
        Self { ir, patterns }
    }
}

pub fn validate_request_inputs(
    ir: Option<&ValidationIr>,
    raw_params: &HashMap<String, String>,
    raw_query: &HashMap<String, String>,
) -> Result<ValidatedInputs, FerrumError> {
    let compiled = ir.cloned().map(CompiledValidation::compile);
    validate_request_inputs_compiled(compiled.as_ref(), raw_params, raw_query)
}

pub fn validate_request_inputs_compiled(
    compiled: Option<&CompiledValidation>,
    raw_params: &HashMap<String, String>,
    raw_query: &HashMap<String, String>,
) -> Result<ValidatedInputs, FerrumError> {
    let mut out = ValidatedInputs::default();
    let Some(spec) = compiled else {
        for (k, v) in raw_params {
            out.params.insert(k.clone(), TypedInput::String(v.clone()));
        }
        for (k, v) in raw_query {
            out.query.insert(k.clone(), TypedInput::String(v.clone()));
        }
        return Ok(out);
    };

    let mut errors = Vec::new();
    for rule in &spec.ir.params {
        match validate_field(
            rule,
            raw_params.get(&rule.name).map(String::as_str),
            &spec.patterns,
        ) {
            Ok(Some(val)) => {
                out.params.insert(rule.name.clone(), val);
            }
            Ok(None) => {}
            Err(mut errs) => errors.append(&mut errs),
        }
    }

    for rule in &spec.ir.query {
        match validate_field(
            rule,
            raw_query.get(&rule.name).map(String::as_str),
            &spec.patterns,
        ) {
            Ok(Some(val)) => {
                out.query.insert(rule.name.clone(), val);
            }
            Ok(None) => {}
            Err(mut errs) => errors.append(&mut errs),
        }
    }

    if !errors.is_empty() {
        return Err(FerrumError::Validation(errors));
    }

    Ok(out)
}

fn validate_field(
    rule: &FieldRule,
    raw: Option<&str>,
    patterns: &HashMap<String, Regex>,
) -> Result<Option<TypedInput>, Vec<String>> {
    let raw_trimmed = raw.map(str::trim).filter(|s| !s.is_empty());
    let Some(val_str) = raw_trimmed else {
        if let Some(default_val) = &rule.default_value {
            return parse_default(rule, default_val).map(Some);
        }
        if rule.required {
            return Err(vec![format!("{} should not be empty", rule.name)]);
        }
        return Ok(None);
    };

    let mut errors = Vec::new();
    let parsed = match &rule.field_type {
        FieldType::String => {
            check_string_constraints(rule, val_str, patterns, &mut errors);
            Some(TypedInput::String(val_str.to_string()))
        }
        FieldType::Int => match val_str.parse::<i64>() {
            Ok(n) => {
                check_numeric_bounds(rule, n as f64, &mut errors);
                Some(TypedInput::Int(n))
            }
            Err(_) => {
                errors.push(format!("{} must be an integer number", rule.name));
                None
            }
        },
        FieldType::Float => match val_str.parse::<f64>() {
            Ok(n) if n.is_finite() => {
                check_numeric_bounds(rule, n, &mut errors);
                Some(TypedInput::Float(n))
            }
            _ => {
                errors.push(format!("{} must be a number", rule.name));
                None
            }
        },
        FieldType::Bool => match val_str.to_ascii_lowercase().as_str() {
            "true" | "1" => Some(TypedInput::Bool(true)),
            "false" | "0" => Some(TypedInput::Bool(false)),
            _ => {
                errors.push(format!("{} must be a boolean value", rule.name));
                None
            }
        },
        FieldType::Uuid => match Uuid::parse_str(val_str) {
            Ok(u) => Some(TypedInput::Uuid(u)),
            Err(_) => {
                errors.push(format!("{} must be a UUID", rule.name));
                None
            }
        },
        FieldType::IsoDate => {
            if DateTime::parse_from_rfc3339(val_str).is_ok()
                || NaiveDate::parse_from_str(val_str, "%Y-%m-%d").is_ok()
            {
                Some(TypedInput::IsoDate(val_str.to_string()))
            } else {
                errors.push(format!(
                    "{} must be a valid ISO 8601 date string",
                    rule.name
                ));
                None
            }
        }
        FieldType::Enum(allowed) => {
            if allowed.iter().any(|a| a == val_str) {
                Some(TypedInput::String(val_str.to_string()))
            } else {
                errors.push(format!(
                    "{} must be one of the following values: {}",
                    rule.name,
                    allowed.join(", ")
                ));
                None
            }
        }
    };

    if errors.is_empty() {
        Ok(parsed)
    } else {
        Err(errors)
    }
}

fn check_string_constraints(
    rule: &FieldRule,
    val: &str,
    patterns: &HashMap<String, Regex>,
    errors: &mut Vec<String>,
) {
    let char_len = val.chars().count();
    if let Some(min_len) = rule.min_len {
        if char_len < min_len {
            errors.push(format!(
                "{} must be longer than or equal to {} characters",
                rule.name, min_len
            ));
        }
    }
    if let Some(max_len) = rule.max_len {
        if char_len > max_len {
            errors.push(format!(
                "{} must be shorter than or equal to {} characters",
                rule.name, max_len
            ));
        }
    }
    if let Some(pattern) = &rule.pattern {
        if let Some(re) = patterns.get(pattern) {
            if !re.is_match(val) {
                errors.push(format!(
                    "{} must match {} regular expression",
                    rule.name, pattern
                ));
            }
        }
    }
}

fn check_numeric_bounds(rule: &FieldRule, val: f64, errors: &mut Vec<String>) {
    if let Some(min) = rule.min {
        if val < min {
            errors.push(format!("{} must not be less than {}", rule.name, min));
        }
    }
    if let Some(max) = rule.max {
        if val > max {
            errors.push(format!("{} must not be greater than {}", rule.name, max));
        }
    }
}

fn parse_default(rule: &FieldRule, default_val: &Value) -> Result<TypedInput, Vec<String>> {
    match (&rule.field_type, default_val) {
        (FieldType::Int, Value::Number(n)) => n
            .as_i64()
            .map(TypedInput::Int)
            .ok_or_else(|| vec![format!("invalid default for {}", rule.name)]),
        (FieldType::Float, Value::Number(n)) => n
            .as_f64()
            .map(TypedInput::Float)
            .ok_or_else(|| vec![format!("invalid default for {}", rule.name)]),
        (FieldType::Bool, Value::Bool(b)) => Ok(TypedInput::Bool(*b)),
        (_, Value::String(s)) => Ok(TypedInput::String(s.clone())),
        _ => Ok(TypedInput::String(default_val.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_query_constraints_with_nestjs_parity() {
        let ir = ValidationIr {
            params: vec![FieldRule {
                name: "id".into(),
                field_type: FieldType::Uuid,
                required: true,
                min: None,
                max: None,
                min_len: None,
                max_len: None,
                pattern: None,
                default_value: None,
            }],
            query: vec![FieldRule {
                name: "limit".into(),
                field_type: FieldType::Int,
                required: false,
                min: Some(1.0),
                max: Some(100.0),
                min_len: None,
                max_len: None,
                pattern: None,
                default_value: Some(Value::from(20)),
            }],
        };

        let mut params = HashMap::new();
        params.insert("id".into(), "not-a-uuid".into());
        let mut query = HashMap::new();
        query.insert("limit".into(), "500".into());

        let err = validate_request_inputs(Some(&ir), &params, &query).unwrap_err();
        let body = err.to_nest_body();
        assert_eq!(body.status_code, 400);
        assert_eq!(body.error, "Bad Request");
    }

    #[test]
    fn compiled_validation_enforces_precompiled_regex() {
        let ir = ValidationIr {
            params: vec![],
            query: vec![FieldRule {
                name: "code".into(),
                field_type: FieldType::String,
                required: true,
                min: None,
                max: None,
                min_len: Some(3),
                max_len: Some(12),
                pattern: Some("^ORD-[0-9]+$".into()),
                default_value: None,
            }],
        };
        let compiled = CompiledValidation::compile(ir);
        let mut q = HashMap::new();
        q.insert("code".into(), "ORD-123".into());
        assert!(validate_request_inputs_compiled(Some(&compiled), &HashMap::new(), &q).is_ok());

        q.insert("code".into(), "bad!".into());
        assert!(validate_request_inputs_compiled(Some(&compiled), &HashMap::new(), &q).is_err());
    }
}
