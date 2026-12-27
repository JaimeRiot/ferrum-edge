use bytes::Bytes;
use ferrum_auth::AuthIdentity;
use ferrum_core::{FerrumError, QueryIr};
use ferrum_pool::PgPool;
use tokio_postgres::types::ToSql;

use crate::sql_compiler::{compile_query_ir, SqlParam};
use crate::validate::ValidatedInputs;

pub async fn execute_query_ir(
    pool: &PgPool,
    ir: &QueryIr,
    inputs: &ValidatedInputs,
    identity: Option<&AuthIdentity>,
) -> Result<Bytes, FerrumError> {
    let plan = compile_query_ir(ir, inputs, identity)?;
    let client = pool.get().await?;

    let data_refs = as_tosql_refs(&plan.params);

    if plan.single {
        let row_opt = client
            .query_opt(&plan.data_sql, &data_refs)
            .await
            .map_err(|e| FerrumError::Database(format!("compiled query failed: {e}")))?;
        let Some(row) = row_opt else {
            return Err(FerrumError::NotFound("Resource not found".into()));
        };
        let json_str: String = row.get(0);
        return Ok(Bytes::from(json_str));
    }

    if let (Some(count_sql), Some(items_field)) = (&plan.count_sql, &plan.items_field) {
        let count_refs = as_tosql_refs(&plan.params[..plan.count_param_len]);
        let (data_res, count_res) = tokio::join!(
            client.query_one(&plan.data_sql, &data_refs),
            client.query_one(count_sql, &count_refs),
        );
        let items_json: String = data_res
            .map_err(|e| FerrumError::Database(format!("data query failed: {e}")))?
            .get(0);
        let total: i64 = count_res
            .map_err(|e| FerrumError::Database(format!("count query failed: {e}")))?
            .get(0);

        let mut out = Vec::with_capacity(items_json.len() + 64);
        out.extend_from_slice(b"{\"");
        out.extend_from_slice(items_field.as_bytes());
        out.extend_from_slice(b"\":");
        out.extend_from_slice(items_json.as_bytes());
        if let Some(total_field) = &plan.total_field {
            out.extend_from_slice(b",\"");
            out.extend_from_slice(total_field.as_bytes());
            out.extend_from_slice(b"\":");
            out.extend_from_slice(total.to_string().as_bytes());
        }
        out.push(b'}');
        return Ok(Bytes::from(out));
    }

    let row = client
        .query_one(&plan.data_sql, &data_refs)
        .await
        .map_err(|e| FerrumError::Database(format!("list query failed: {e}")))?;
    let json_str: String = row.get(0);
    Ok(Bytes::from(json_str))
}

fn as_tosql_refs(params: &[SqlParam]) -> Vec<&(dyn ToSql + Sync)> {
    params
        .iter()
        .map(|p| match p {
            SqlParam::Text(s) => s as &(dyn ToSql + Sync),
            SqlParam::Int8(n) => n as &(dyn ToSql + Sync),
            SqlParam::Float8(f) => f as &(dyn ToSql + Sync),
            SqlParam::Bool(b) => b as &(dyn ToSql + Sync),
            SqlParam::Uuid(u) => u as &(dyn ToSql + Sync),
            SqlParam::TextList(v) => v as &(dyn ToSql + Sync),
        })
        .collect()
}
