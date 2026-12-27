use std::collections::HashMap;

use bytes::Buf;

/// Metadata for a PostgreSQL relation received via `pgoutput` Relation ('R') messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationMeta {
    pub id: u32,
    pub namespace: String,
    pub name: String,
    pub columns: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TupleChange {
    pub relation_id: u32,
    pub tenant_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgOutputEvent {
    Begin { xid: u32 },
    Relation(RelationMeta),
    Insert(TupleChange),
    Update(TupleChange),
    Delete(TupleChange),
    Truncate(Vec<u32>),
    Commit,
    Unknown(u8),
}

/// Decodes a binary `pgoutput` message frame into a structured `PgOutputEvent`.
pub fn decode_pgoutput(
    mut buf: &[u8],
    relations: &HashMap<u32, RelationMeta>,
    tenant_col_names: &[&str],
) -> Option<PgOutputEvent> {
    if !buf.has_remaining() {
        return None;
    }
    let tag = buf.get_u8();
    match tag {
        b'B' => {
            if buf.remaining() < 20 {
                return None;
            }
            let _final_lsn = buf.get_u64();
            let _commit_ts = buf.get_i64();
            let xid = buf.get_u32();
            Some(PgOutputEvent::Begin { xid })
        }
        b'C' => Some(PgOutputEvent::Commit),
        b'R' => {
            if buf.remaining() < 7 {
                return None;
            }
            let id = buf.get_u32();
            let namespace = read_cstr(&mut buf)?;
            let name = read_cstr(&mut buf)?;
            if !buf.has_remaining() {
                return None;
            }
            let _replica_identity = buf.get_u8();
            if buf.remaining() < 2 {
                return None;
            }
            let num_cols = buf.get_u16() as usize;
            let mut columns = Vec::with_capacity(num_cols);
            for _ in 0..num_cols {
                if !buf.has_remaining() {
                    return None;
                }
                let _flags = buf.get_u8();
                let col_name = read_cstr(&mut buf)?;
                if buf.remaining() < 8 {
                    return None;
                }
                let _type_oid = buf.get_u32();
                let _type_mod = buf.get_i32();
                columns.push(col_name);
            }
            Some(PgOutputEvent::Relation(RelationMeta {
                id,
                namespace,
                name,
                columns,
            }))
        }
        b'I' => {
            if buf.remaining() < 5 {
                return None;
            }
            let relation_id = buf.get_u32();
            let _tuple_tag = buf.get_u8(); // 'N'
            let tenant_id =
                extract_tenant_from_tuple(&mut buf, relations.get(&relation_id), tenant_col_names);
            Some(PgOutputEvent::Insert(TupleChange {
                relation_id,
                tenant_id,
            }))
        }
        b'U' => {
            if buf.remaining() < 5 {
                return None;
            }
            let relation_id = buf.get_u32();
            let next = buf.get_u8();
            if next == b'K' || next == b'O' {
                // Skip old/key tuple and parse new tuple if present
                let old_tenant = extract_tenant_from_tuple(
                    &mut buf,
                    relations.get(&relation_id),
                    tenant_col_names,
                );
                if buf.has_remaining() && buf.get_u8() == b'N' {
                    let new_tenant = extract_tenant_from_tuple(
                        &mut buf,
                        relations.get(&relation_id),
                        tenant_col_names,
                    );
                    // If a row changed tenant_id, return None so BOTH old and new tenants are invalidated
                    let effective_tenant = match (old_tenant, new_tenant) {
                        (Some(o), Some(n)) if o != n => None,
                        (o, n) => n.or(o),
                    };
                    return Some(PgOutputEvent::Update(TupleChange {
                        relation_id,
                        tenant_id: effective_tenant,
                    }));
                }
                return Some(PgOutputEvent::Update(TupleChange {
                    relation_id,
                    tenant_id: old_tenant,
                }));
            }
            let tenant_id =
                extract_tenant_from_tuple(&mut buf, relations.get(&relation_id), tenant_col_names);
            Some(PgOutputEvent::Update(TupleChange {
                relation_id,
                tenant_id,
            }))
        }
        b'D' => {
            if buf.remaining() < 5 {
                return None;
            }
            let relation_id = buf.get_u32();
            let _key_or_old = buf.get_u8();
            let tenant_id =
                extract_tenant_from_tuple(&mut buf, relations.get(&relation_id), tenant_col_names);
            Some(PgOutputEvent::Delete(TupleChange {
                relation_id,
                tenant_id,
            }))
        }
        b'T' => {
            if buf.remaining() < 5 {
                return None;
            }
            let num_rels = buf.get_u32() as usize;
            let _options = buf.get_u8();
            let mut rels = Vec::with_capacity(num_rels);
            for _ in 0..num_rels {
                if buf.remaining() < 4 {
                    break;
                }
                rels.push(buf.get_u32());
            }
            Some(PgOutputEvent::Truncate(rels))
        }
        other => Some(PgOutputEvent::Unknown(other)),
    }
}

fn read_cstr(buf: &mut &[u8]) -> Option<String> {
    let pos = buf.iter().position(|&b| b == 0)?;
    let s = String::from_utf8_lossy(&buf[..pos]).into_owned();
    buf.advance(pos + 1);
    Some(s)
}

fn extract_tenant_from_tuple(
    buf: &mut &[u8],
    rel: Option<&RelationMeta>,
    tenant_col_names: &[&str],
) -> Option<String> {
    if buf.remaining() < 2 {
        return None;
    }
    let num_cols = buf.get_u16() as usize;
    let mut found_tenant = None;
    for idx in 0..num_cols {
        if !buf.has_remaining() {
            break;
        }
        let col_kind = buf.get_u8();
        match col_kind {
            b'n' | b'u' => {}
            b't' => {
                if buf.remaining() < 4 {
                    break;
                }
                let len = buf.get_u32() as usize;
                if buf.remaining() < len {
                    break;
                }
                let val_bytes = &buf[..len];
                if found_tenant.is_none() {
                    if let Some(meta) = rel {
                        if let Some(col_name) = meta.columns.get(idx) {
                            if tenant_col_names
                                .iter()
                                .any(|c| c.eq_ignore_ascii_case(col_name))
                            {
                                found_tenant =
                                    Some(String::from_utf8_lossy(val_bytes).into_owned());
                            }
                        }
                    }
                }
                buf.advance(len);
            }
            b'b' => {
                if buf.remaining() < 4 {
                    break;
                }
                let len = buf.get_u32() as usize;
                if buf.remaining() < len {
                    break;
                }
                buf.advance(len);
            }
            _ => break,
        }
    }
    found_tenant
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BufMut;

    #[test]
    fn decodes_relation_and_insert_with_tenant() {
        let mut rel_msg = Vec::new();
        rel_msg.put_u8(b'R');
        rel_msg.put_u32(101);
        rel_msg.put_slice(b"public\0");
        rel_msg.put_slice(b"orders\0");
        rel_msg.put_u8(b'd');
        rel_msg.put_u16(2);
        // col 0: id
        rel_msg.put_u8(1);
        rel_msg.put_slice(b"id\0");
        rel_msg.put_u32(23);
        rel_msg.put_i32(-1);
        // col 1: tenant_id
        rel_msg.put_u8(0);
        rel_msg.put_slice(b"tenant_id\0");
        rel_msg.put_u32(25);
        rel_msg.put_i32(-1);

        let mut relations = HashMap::new();
        let ev = decode_pgoutput(&rel_msg, &relations, &["tenant_id"]).unwrap();
        let PgOutputEvent::Relation(meta) = ev else {
            panic!("expected Relation");
        };
        assert_eq!(meta.name, "orders");
        relations.insert(meta.id, meta);

        let mut ins_msg = Vec::new();
        ins_msg.put_u8(b'I');
        ins_msg.put_u32(101);
        ins_msg.put_u8(b'N');
        ins_msg.put_u16(2);
        ins_msg.put_u8(b't');
        ins_msg.put_u32(2);
        ins_msg.put_slice(b"42");
        ins_msg.put_u8(b't');
        ins_msg.put_u32(9);
        ins_msg.put_slice(b"tenant-99");

        let ev2 = decode_pgoutput(&ins_msg, &relations, &["tenant_id"]).unwrap();
        assert_eq!(
            ev2,
            PgOutputEvent::Insert(TupleChange {
                relation_id: 101,
                tenant_id: Some("tenant-99".into())
            })
        );
    }
}
