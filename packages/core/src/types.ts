export const MANIFEST_VERSION = "1.0";

export type HttpMethod =
  | "GET"
  | "HEAD"
  | "POST"
  | "PUT"
  | "PATCH"
  | "DELETE"
  | "OPTIONS";

export type RouteMode =
  | "COMPILED_DIRECT"
  | "EDGE_CACHED_PROXY"
  | "PASS_THROUGH";

export interface FerrumManifest {
  version: string;
  integrity_sha256: string;
  routes: RouteSpec[];
}

export interface RouteSpec {
  id: string;
  method: HttpMethod;
  path_pattern: string;
  mode: RouteMode;
  auth: RouteAuthSpec;
  cache_policy?: CachePolicy | null;
  invalidate_tables?: string[];
  validation_ir?: ValidationIr | null;
  query_ir?: QueryIr | null;
  rollout?: RolloutPolicy;
  reason?: string | null;
}

export interface RouteAuthSpec {
  required: boolean;
  required_roles?: string[];
  rate_limit_rps?: number | null;
  rate_limit_burst?: number | null;
}

export interface CachePolicy {
  ttl_ms: number;
  swr_ms?: number | null;
  vary_headers?: string[];
  vary_claims?: string[];
  depends_on_tables?: string[];
  scope_by_user?: boolean;
  tenant_claim?: string | null;
}

export interface RolloutPolicy {
  shadow?: boolean;
  canary_percent?: number | null;
}

export interface ValidationIr {
  params: FieldRule[];
  query: FieldRule[];
}

export type FieldType =
  | "string"
  | "int"
  | "float"
  | "bool"
  | "uuid"
  | "iso_date"
  | { enum: string[] };

export interface FieldRule {
  name: string;
  field_type: FieldType;
  required?: boolean;
  min?: number | null;
  max?: number | null;
  min_len?: number | null;
  max_len?: number | null;
  pattern?: string | null;
  default_value?: unknown;
}

export interface QueryIr {
  root_table: string;
  single?: boolean;
  columns: ColumnSelection[];
  filters?: FilterNode[];
  relations?: RelationIr[];
  order_by?: OrderByIr[];
  limit?: LimitSpec | null;
  offset?: OffsetSpec | null;
  tenant_column?: string | null;
  include_total_count?: boolean;
  response_envelope?: {
    items_field: string;
    total_field?: string | null;
  } | null;
}

export interface ColumnSelection {
  db_column: string;
  json_key: string;
  pg_type: string;
}

export type FilterOp =
  | "eq"
  | "ne"
  | "gt"
  | "gte"
  | "lt"
  | "lte"
  | "ilike"
  | "in"
  | "is_null";

export type ValueSource =
  | { kind: "param"; name: string }
  | { kind: "query"; name: string }
  | { kind: "claim"; name: string }
  | { kind: "literal"; value: unknown };

export interface FilterNode {
  column: string;
  op: FilterOp;
  value: ValueSource;
}

export interface RelationIr {
  json_key: string;
  target_table: string;
  relation_type: "one" | "many";
  local_column: string;
  foreign_column: string;
  columns: ColumnSelection[];
  order_by?: OrderByIr[];
  limit?: number | null;
}

export interface OrderByIr {
  column: string;
  direction: "ASC" | "DESC";
}

export type LimitSpec =
  | { kind: "fixed"; value: number }
  | { kind: "query"; name: string; default: number; max: number };

export type OffsetSpec =
  | { kind: "fixed"; value: number }
  | { kind: "query"; name: string; default: number }
  | {
      kind: "page";
      query_name: string;
      limit_query_name: string;
      default_limit: number;
    };

export interface EdgeConfigJson {
  instance_id?: string;
  listen_addr?: string;
  upstream_url?: string;
  manifest_path?: string;
  cache_max_bytes?: number;
  ryow_window_ms?: number;
  ryow_secret?: string;
  shutdown_drain_secs?: number;
  upstream_timeout_ms?: number;
  postgres?: {
    dsn: string;
    max_connections?: number;
    min_idle?: number;
    acquire_timeout_ms?: number;
    ssl_mode?: "disable" | "require" | "verify-ca" | "verify-full";
    ca_pem_path?: string;
  };
  cdc?: {
    enabled: boolean;
    dsn: string;
    publication_name?: string;
    slot_name?: string;
    per_replica_slot?: boolean;
    drop_slot_on_shutdown?: boolean;
    ssl_mode?: "disable" | "require" | "verify-ca" | "verify-full";
    ca_pem_path?: string;
  };
  redis?: {
    url: string;
    key_prefix?: string;
    l2_cache_enabled?: boolean;
    distributed_rate_limit?: boolean;
    op_timeout_ms?: number;
  };
  auth?: {
    jwks_url?: string;
    hs256_secret?: string;
    pem_public_key?: string;
    issuer?: string;
    audience?: string;
    tenant_claim?: string;
    subject_claim?: string;
    roles_claim?: string;
  };
  rate_limit?: {
    enabled: boolean;
    requests_per_second: number;
    burst_size: number;
  };
}
