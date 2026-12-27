use ferrum_auth::AuthIdentity;
use ferrum_core::{
    ColumnSelection, FerrumError, FilterOp, LimitSpec, OffsetSpec, OrderDirection, QueryIr,
    RelationIr, RelationType, ValueSource,
};
use serde_json::Value;
use uuid::Uuid;

use crate::validate::{TypedInput, ValidatedInputs};

#[derive(Debug, Clone)]
pub enum SqlParam {
    Text(String),
    Int8(i64),
    Float8(f64),
    Bool(bool),
    Uuid(Uuid),
    TextList(Vec<String>),
}

#[derive(Debug, Clone)]
pub struct SqlPlan {
    pub data_sql: String,
    pub count_sql: Option<String>,
    pub params: Vec<SqlParam>,
    pub count_param_len: usize,
    pub single: bool,
    pub items_field: Option<String>,
    pub total_field: Option<String>,
}

/// Compiles a declarative `QueryIr` into parameterized PostgreSQL queries
/// using `LEFT JOIN LATERAL` + `jsonb_build_object` / `jsonb_agg` to resolve
/// nested relations without N+1 roundtrips.
pub fn compile_query_ir(
    ir: &QueryIr,
    inputs: &ValidatedInputs,
    identity: Option<&AuthIdentity>,
) -> Result<SqlPlan, FerrumError> {
    let mut params: Vec<SqlParam> = Vec::new();
    let mut where_clauses: Vec<String> = Vec::new();

    if let Some(tenant_col) = &ir.tenant_column {
        let tid = identity
            .and_then(|id| id.tenant_id.clone())
            .ok_or_else(|| FerrumError::Forbidden("Missing tenant scope in token".into()))?;
        params.push(SqlParam::Text(tid));
        where_clauses.push(format!("r.{} = ${}", quote_ident(tenant_col), params.len()));
    }

    for filter in &ir.filters {
        if filter.op == FilterOp::IsNull {
            where_clauses.push(format!("r.{} IS NULL", quote_ident(&filter.column)));
            continue;
        }
        let Some(resolved) = resolve_value(&filter.value, inputs, identity)? else {
            continue;
        };
        let placeholder = match (&filter.op, resolved) {
            (FilterOp::In, SqlParam::Text(csv)) => {
                let items: Vec<String> = csv
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string)
                    .collect();
                params.push(SqlParam::TextList(items));
                format!("r.{} = ANY(${})", quote_ident(&filter.column), params.len())
            }
            (_, param) => {
                params.push(param);
                let op_sql = match filter.op {
                    FilterOp::Eq => "=",
                    FilterOp::Ne => "<>",
                    FilterOp::Gt => ">",
                    FilterOp::Gte => ">=",
                    FilterOp::Lt => "<",
                    FilterOp::Lte => "<=",
                    FilterOp::Ilike => "ILIKE",
                    FilterOp::In => "=",
                    FilterOp::IsNull => "IS NULL",
                };
                format!(
                    "r.{} {} ${}",
                    quote_ident(&filter.column),
                    op_sql,
                    params.len()
                )
            }
        };
        where_clauses.push(placeholder);
    }

    let where_sql = if where_clauses.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", where_clauses.join(" AND "))
    };
    let count_param_len = params.len();

    let count_sql = if ir.include_total_count && !ir.single {
        Some(format!(
            "SELECT COUNT(*)::bigint FROM {} r{}",
            quote_table(&ir.root_table),
            where_sql
        ))
    } else {
        None
    };

    let mut json_pairs = build_json_pairs("r", &ir.columns);
    let mut lateral_joins = Vec::new();
    for (idx, rel) in ir.relations.iter().enumerate() {
        let rel_alias = format!("rel_{idx}");
        let rel_join = compile_relation_join(rel, &rel_alias);
        lateral_joins.push(rel_join);
        let fallback = match rel.relation_type {
            RelationType::Many => format!("COALESCE({rel_alias}.val, '[]'::jsonb)"),
            RelationType::One => format!("{rel_alias}.val"),
        };
        json_pairs.push(format!("{} , {}", quote_literal(&rel.json_key), fallback));
    }

    let order_sql = if ir.order_by.is_empty() {
        String::new()
    } else {
        let parts: Vec<String> = ir
            .order_by
            .iter()
            .map(|o| {
                let dir = match o.direction {
                    OrderDirection::Asc => "ASC",
                    OrderDirection::Desc => "DESC",
                };
                format!("r.{} {}", quote_ident(&o.column), dir)
            })
            .collect();
        format!(" ORDER BY {}", parts.join(", "))
    };

    let resolved_limit = if ir.single {
        Some(1u32)
    } else {
        ir.limit.as_ref().map(|l| resolve_limit(l, inputs))
    };

    let resolved_offset = if ir.single {
        None
    } else {
        ir.offset
            .as_ref()
            .map(|o| resolve_offset(o, inputs, resolved_limit.unwrap_or(20)))
    };

    let mut pagination_sql = String::new();
    if let Some(lim) = resolved_limit {
        params.push(SqlParam::Int8(i64::from(lim)));
        pagination_sql.push_str(&format!(" LIMIT ${}", params.len()));
    }
    if let Some(off) = resolved_offset {
        params.push(SqlParam::Int8(i64::from(off)));
        pagination_sql.push_str(&format!(" OFFSET ${}", params.len()));
    }

    let row_obj_sql = format!("jsonb_build_object({})", json_pairs.join(", "));
    let joins_sql = if lateral_joins.is_empty() {
        String::new()
    } else {
        format!(" {}", lateral_joins.join(" "))
    };

    let inner_select = format!(
        "SELECT {row_obj_sql} AS row_json FROM {} r{joins_sql}{where_sql}{order_sql}{pagination_sql}",
        quote_table(&ir.root_table)
    );

    let data_sql = if ir.single {
        format!("SELECT row_json::text FROM ({inner_select}) sub LIMIT 1")
    } else {
        format!("SELECT COALESCE(jsonb_agg(row_json), '[]'::jsonb)::text FROM ({inner_select}) sub")
    };

    let (items_field, total_field) = match &ir.response_envelope {
        Some(env) => (Some(env.items_field.clone()), env.total_field.clone()),
        None => (None, None),
    };

    Ok(SqlPlan {
        data_sql,
        count_sql,
        params,
        count_param_len,
        single: ir.single,
        items_field,
        total_field,
    })
}

fn compile_relation_join(rel: &RelationIr, alias: &str) -> String {
    let pairs = build_json_pairs("t", &rel.columns);
    let obj = format!("jsonb_build_object({})", pairs.join(", "));
    let order = if rel.order_by.is_empty() {
        String::new()
    } else {
        let parts: Vec<String> = rel
            .order_by
            .iter()
            .map(|o| {
                let dir = match o.direction {
                    OrderDirection::Asc => "ASC",
                    OrderDirection::Desc => "DESC",
                };
                format!("t.{} {}", quote_ident(&o.column), dir)
            })
            .collect();
        format!(" ORDER BY {}", parts.join(", "))
    };
    let limit = match rel.relation_type {
        RelationType::One => " LIMIT 1".to_string(),
        RelationType::Many => rel.limit.map(|l| format!(" LIMIT {l}")).unwrap_or_default(),
    };

    let inner = format!(
        "SELECT {obj} AS item FROM {} t WHERE t.{} = r.{}{}{}",
        quote_table(&rel.target_table),
        quote_ident(&rel.foreign_column),
        quote_ident(&rel.local_column),
        order,
        limit
    );

    match rel.relation_type {
        RelationType::Many => format!(
            "LEFT JOIN LATERAL (SELECT COALESCE(jsonb_agg(item), '[]'::jsonb) AS val FROM ({inner}) rel_sub) {alias} ON TRUE"
        ),
        RelationType::One => format!(
            "LEFT JOIN LATERAL (SELECT item AS val FROM ({inner}) rel_sub LIMIT 1) {alias} ON TRUE"
        ),
    }
}

fn build_json_pairs(alias: &str, cols: &[ColumnSelection]) -> Vec<String> {
    cols.iter()
        .map(|c| {
            let expr = if c.pg_type.eq_ignore_ascii_case("timestamptz")
                || c.pg_type.eq_ignore_ascii_case("timestamp")
            {
                // Match JS Date.toISOString() millisecond UTC formatting
                format!(
                    "CASE WHEN {alias}.{col} IS NULL THEN NULL ELSE to_char({alias}.{col} AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') END",
                    col = quote_ident(&c.db_column)
                )
            } else if c.pg_type.eq_ignore_ascii_case("bigint")
                || c.pg_type.eq_ignore_ascii_case("int8")
            {
                format!("{alias}.{col}::text", col = quote_ident(&c.db_column))
            } else {
                format!("{alias}.{col}", col = quote_ident(&c.db_column))
            };
            format!("{}, {}", quote_literal(&c.json_key), expr)
        })
        .collect()
}

fn resolve_value(
    src: &ValueSource,
    inputs: &ValidatedInputs,
    identity: Option<&AuthIdentity>,
) -> Result<Option<SqlParam>, FerrumError> {
    match src {
        ValueSource::Param { name } => {
            let val = inputs.params.get(name).ok_or_else(|| {
                FerrumError::Validation(vec![format!("{name} should not be empty")])
            })?;
            Ok(Some(typed_to_sql(val)))
        }
        ValueSource::Query { name } => Ok(inputs.query.get(name).map(typed_to_sql)),
        ValueSource::Claim { name } => {
            let val = identity
                .and_then(|id| id.get_claim_str(name))
                .ok_or_else(|| FerrumError::Forbidden(format!("Missing claim '{name}'")))?;
            Ok(Some(SqlParam::Text(val)))
        }
        ValueSource::Literal { value } => Ok(json_to_sql(value)),
    }
}

fn typed_to_sql(t: &TypedInput) -> SqlParam {
    match t {
        TypedInput::String(s) | TypedInput::IsoDate(s) => SqlParam::Text(s.clone()),
        TypedInput::Int(n) => SqlParam::Int8(*n),
        TypedInput::Float(f) => SqlParam::Float8(*f),
        TypedInput::Bool(b) => SqlParam::Bool(*b),
        TypedInput::Uuid(u) => SqlParam::Uuid(*u),
    }
}

fn json_to_sql(v: &Value) -> Option<SqlParam> {
    match v {
        Value::String(s) => Some(SqlParam::Text(s.clone())),
        Value::Number(n) => n
            .as_i64()
            .map(SqlParam::Int8)
            .or_else(|| n.as_f64().map(SqlParam::Float8)),
        Value::Bool(b) => Some(SqlParam::Bool(*b)),
        _ => None,
    }
}

fn resolve_limit(spec: &LimitSpec, inputs: &ValidatedInputs) -> u32 {
    match spec {
        LimitSpec::Fixed { value } => *value,
        LimitSpec::Query { name, default, max } => inputs
            .query
            .get(name)
            .and_then(TypedInput::as_i64)
            .map(|v| (v.max(1) as u32).min(*max))
            .unwrap_or(*default),
    }
}

fn resolve_offset(spec: &OffsetSpec, inputs: &ValidatedInputs, effective_limit: u32) -> u32 {
    match spec {
        OffsetSpec::Fixed { value } => *value,
        OffsetSpec::Query { name, default } => inputs
            .query
            .get(name)
            .and_then(TypedInput::as_i64)
            .map(|v| v.max(0) as u32)
            .unwrap_or(*default),
        OffsetSpec::Page {
            query_name,
            limit_query_name: _,
            default_limit: _,
        } => {
            let page = inputs
                .query
                .get(query_name)
                .and_then(TypedInput::as_i64)
                .map(|v| v.max(1) as u32)
                .unwrap_or(1);
            page.saturating_sub(1).saturating_mul(effective_limit)
        }
    }
}

fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn quote_table(s: &str) -> String {
    if let Some((schema, table)) = s.split_once('.') {
        format!("{}.{}", quote_ident(schema), quote_ident(table))
    } else {
        quote_ident(s)
    }
}

fn quote_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrum_core::{FilterNode, OrderByIr};
    use std::collections::HashMap;

    #[test]
    fn compiles_anti_n_plus_one_query_with_tenant_isolation() {
        let ir = QueryIr {
            root_table: "orders".into(),
            single: false,
            columns: vec![
                ColumnSelection {
                    db_column: "id".into(),
                    json_key: "id".into(),
                    pg_type: "uuid".into(),
                },
                ColumnSelection {
                    db_column: "status".into(),
                    json_key: "status".into(),
                    pg_type: "text".into(),
                },
            ],
            filters: vec![FilterNode {
                column: "status".into(),
                op: FilterOp::Eq,
                value: ValueSource::Query {
                    name: "status".into(),
                },
            }],
            relations: vec![RelationIr {
                json_key: "items".into(),
                target_table: "order_items".into(),
                relation_type: RelationType::Many,
                local_column: "id".into(),
                foreign_column: "order_id".into(),
                columns: vec![ColumnSelection {
                    db_column: "sku".into(),
                    json_key: "sku".into(),
                    pg_type: "text".into(),
                }],
                order_by: vec![],
                limit: None,
            }],
            order_by: vec![OrderByIr {
                column: "created_at".into(),
                direction: OrderDirection::Desc,
            }],
            limit: Some(LimitSpec::Query {
                name: "limit".into(),
                default: 20,
                max: 100,
            }),
            offset: Some(OffsetSpec::Page {
                query_name: "page".into(),
                limit_query_name: "limit".into(),
                default_limit: 20,
            }),
            tenant_column: Some("tenant_id".into()),
            include_total_count: true,
            response_envelope: Some(ferrum_core::ResponseEnvelope {
                items_field: "data".into(),
                total_field: Some("total".into()),
            }),
        };

        let mut q = HashMap::new();
        q.insert("status".into(), TypedInput::String("paid".into()));
        q.insert("page".into(), TypedInput::Int(2));
        let inputs = ValidatedInputs {
            params: HashMap::new(),
            query: q,
        };
        let identity = AuthIdentity {
            subject: Some("u1".into()),
            tenant_id: Some("tenant-7".into()),
            roles: vec![],
            claims: Default::default(),
        };

        let plan = compile_query_ir(&ir, &inputs, Some(&identity)).unwrap();
        assert!(plan.data_sql.contains("LEFT JOIN LATERAL"));
        assert!(plan.data_sql.contains("r.\"tenant_id\" = $1"));
        assert!(plan.data_sql.contains("r.\"status\" = $2"));
        assert!(plan.count_sql.is_some());
        assert_eq!(plan.params.len(), 4); // tenant, status, limit, offset
    }
}
