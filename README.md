# FerrumEdge (`@ferrum-edge`)

[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-blue.svg)](LICENSE-MIT)
[![Rust](https://img.shields.io/badge/engine-Rust%20(Axum%20%2B%20Tokio)-orange.svg)](Cargo.toml)
[![NestJS](https://img.shields.io/badge/framework-NestJS%2010%2F11-red.svg)](packages/nestjs/package.json)
[![PostgreSQL](https://img.shields.io/badge/database-PostgreSQL%2016%2B-336791.svg)](crates/ferrum-pool/src/lib.rs)

**Native Rust edge accelerator and static NestJS + Drizzle compiler distributed via NPM.**  
Keep writing controllers, DTOs, and Drizzle queries in TypeScript—no Rust toolchain or code rewrites required.

<details>
<summary><strong>🇪🇸 Documentación completa en Español (haz clic para desplegar)</strong></summary>

### ¿Por qué FerrumEdge?

Cruzar el puente FFI entre Node.js y Rust en *cada* petición añade coste de serialización. **FerrumEdge invierte el flujo:** un binario precompilado en Rust se coloca delante de tu aplicación NestJS para resolver autenticación JWT en el borde, *rate limiting* GCRA, caché en memoria con invalidación automática vía replicación lógica de PostgreSQL (`pgoutput`) y consultas directas compiladas **sin despertar a V8**, delegando a NestJS únicamente las mutaciones y la lógica imperativa compleja.

### Benchmarks Medidos (NestJS 11 + Drizzle + PostgreSQL 16 reales)

Medidos localmente con [`examples/nestjs-drizzle-app`](examples/nestjs-drizzle-app/src/bench-real.ts) (`2,000` peticiones, concurrencia `24`, validación JWT `HS256` activa, PostgreSQL 16 en Docker con `wal_level=logical` y órdenes con 10 ítems relacionados):

| Endpoint y Modo | Rendimiento | p50 | p95 | p99 |
| :--- | :---: | :---: | :---: | :---: |
| **NestJS + Drizzle Directo** (`GET /api/orders/:id`, 10 ítems) | 4,605 RPS | 4.28 ms | 7.94 ms | 31.27 ms |
| **FerrumEdge Fase 2 `COMPILED_DIRECT`** (`GET /api/orders/:id`, sin caché) | **7,152 RPS (+55%)** | **2.96 ms** | **6.41 ms** | **12.14 ms (-61%)** |
| **NestJS Directo** (`GET /api/orders/summary`) | 9,356 RPS | 2.25 ms | 4.71 ms | 6.25 ms |
| **FerrumEdge Fase 1 `Edge Cache HIT`** (`GET /api/orders/summary`) | **16,255 RPS (+74%)** | **1.28 ms** | **2.27 ms** | **5.76 ms** |

### Inicio Rápido en 5 Minutos

1. **Instalar paquetes NPM** (sin instalar `cargo` ni `rustc`):
   ```bash
   npm install @ferrum-edge/nestjs
   npm install -D @ferrum-edge/cli
   ```
2. **Registrar `FerrumEdgeModule` y decoradores opcionales en NestJS:**
   - `@EdgeDirect({ tenantColumn: "tenant_id" })`: compila consultas Drizzle (`db.query.*` / `db.select().from(...)` en controladores o servicios inyectados) a SQL `LEFT JOIN LATERAL` directo en Rust, evitando N+1.
   - `@EdgeCache({ ttlMs, swrMs, dependsOnTables, tenantClaim })`: cachea respuestas en memoria `moka` con aislamiento multi-tenant e invalidación sub-50ms vía PostgreSQL CDC (`pgoutput`).
   - `@EdgeInvalidate(["orders"])`: invalida caché al completar mutaciones y protege consistencia *Read-Your-Own-Writes* (RYOW).
   - `@EdgeBypass()`: fuerza paso directo intacto a NestJS (streaming, webhooks, etc.).
3. **Inspeccionar, compilar y ejecutar:**
   ```bash
   npx ferrum-edge init
   npx ferrum-edge doctor
   npx ferrum-edge inspect --tsconfig ./tsconfig.json
   npx ferrum-edge compile --tsconfig ./tsconfig.json --out ./dist/ferrum.manifest.json
   npx ferrum-edge start --config ./ferrum.config.json --manifest ./dist/ferrum.manifest.json
   ```

### Operación, TLS y Despliegue sin Fricción

- **PostgreSQL administrado con TLS:** soporta `sslmode=disable|require|verify-ca|verify-full` en el DSN o mediante `ssl_mode` y `ca_pem_path` en `postgres` y `cdc` usando `rustls`.
- **Con o sin CDC:** si tu PostgreSQL tiene `wal_level = logical`, la invalidación ocurre en tiempo real desde el WAL; si no, desactiva `cdc.enabled` y usa `@EdgeInvalidate` + `ttlMs`.
- **Rollout seguro (`Shadow` y `Canary`):** activa `shadow: true` en `@EdgeDirect` para comparar en vivo la respuesta JSON de NestJS contra Rust (`ferrum_shadow_matches_total` en `/_ferrum/metrics`) antes de enviar tráfico real con `canaryPercent`.

</details>

---

## Why FerrumEdge?

Bridging Node.js and Rust on *every* request via FFI adds serialization overhead. **FerrumEdge reverses the data flow:** a prebuilt Rust binary sits in front of your NestJS app, handling edge auth, rate limiting, lock-free response caching, PostgreSQL CDC invalidation, and compiled direct SQL reads **without waking V8**, while forwarding mutations and complex business logic straight to NestJS.

```mermaid
flowchart LR
    Client["HTTP Client"] --> Edge["FerrumEdge (Rust Binary)"]
    subgraph Engine["@ferrum-edge Engine"]
        Edge --> Guard["JWT / JWKS + GCRA Rate Limiter"]
        Guard --> Route{"Manifest Mode"}
        Route -- "PASS_THROUGH / Mutation" --> Proxy["HTTP Streaming Proxy"]
        Route -- "EDGE_CACHED_PROXY (Hit)" --> Cache["Moka Lock-Free Cache"]
        Route -- "COMPILED_DIRECT (Phase 2)" --> Direct["SQL Runner (LEFT JOIN LATERAL)"]
        CDC["Postgres WAL (pgoutput)"] -. "Sub-50ms Invalidation" .-> Cache
    end
    Proxy --> Nest["Your NestJS App"]
    Nest --> PG[("PostgreSQL")]
    Direct --> PG
```

---

## Measured Benchmarks (Real NestJS 11 + Drizzle + PostgreSQL 16)

Measured locally via [`examples/nestjs-drizzle-app`](examples/nestjs-drizzle-app/src/bench-real.ts) (`2,000` requests, concurrency `24`, HS256 JWT verification enabled, Docker PostgreSQL 16 with `wal_level=logical` and 10-item relational orders):

| Endpoint & Mode | Throughput | p50 | p95 | p99 |
| :--- | :---: | :---: | :---: | :---: |
| **NestJS + Drizzle Direct** (`GET /api/orders/:id`, 10 items) | 4,605 RPS | 4.28 ms | 7.94 ms | 31.27 ms |
| **FerrumEdge Phase 2 `COMPILED_DIRECT`** (`GET /api/orders/:id`, uncached) | **7,152 RPS (+55%)** | **2.96 ms** | **6.41 ms** | **12.14 ms (-61%)** |
| **NestJS Direct** (`GET /api/orders/summary`) | 9,356 RPS | 2.25 ms | 4.71 ms | 6.25 ms |
| **FerrumEdge Phase 1 `Edge Cache HIT`** (`GET /api/orders/summary`) | **16,255 RPS (+74%)** | **1.28 ms** | **2.27 ms** | **5.76 ms** |

> Reproduce on your machine with Docker running:
> ```bash
> pnpm --filter @ferrum-edge/example-nestjs-drizzle bench
> ```
> *Note: Load generation uses Node `fetch()` on localhost, so the Node client caps peak cached RPS; `COMPILED_DIRECT` executes uncached relational reads in 1 PostgreSQL roundtrip (`LEFT JOIN LATERAL` + `jsonb_agg`), cutting tail latency p99 by 61%.*

---

## Quick Start (5 Minutes)

### 1. Install the NPM packages

```bash
npm install @ferrum-edge/nestjs
npm install -D @ferrum-edge/cli
```

No `cargo` or `rustc` is needed—`@ferrum-edge/core` resolves the prebuilt native binary for your OS/CPU via `optionalDependencies` (or `FERRUM_BIN_PATH` in local monorepo development).

### 2. Wire `FerrumEdgeModule` & optional decorators in NestJS

```ts
import { Module } from "@nestjs/common";
import { FerrumEdgeModule } from "@ferrum-edge/nestjs";

@Module({
  imports: [FerrumEdgeModule.forRoot({ serviceName: "orders-api" })],
})
export class AppModule {}
```

Annotate only the routes you want to accelerate—everything else stays `PASS_THROUGH` to NestJS:

```ts
import { Controller, Get, Param, Post, Query, UseGuards } from "@nestjs/common";
import { EdgeBypass, EdgeCache, EdgeDirect, EdgeInvalidate } from "@ferrum-edge/nestjs";
import { eq } from "drizzle-orm";

@Controller("api/orders")
@UseGuards(JwtAuthGuard)
export class OrdersController {
  // Phase 2: compiled AST -> direct Rust SQL (anti-N+1, tenant-isolated)
  @Get(":id")
  @EdgeDirect({ tenantColumn: "tenant_id" })
  getOrderById(@Param("id") id: string) {
    return this.db.query.orders.findFirst({
      where: eq(orders.id, id),
      with: { items: true },
    });
  }

  // Phase 1: cached at Rust edge, invalidated via Postgres WAL or @EdgeInvalidate
  @Get("summary")
  @EdgeCache({
    ttlMs: 30_000,
    swrMs: 5_000,
    dependsOnTables: ["orders", "order_items"],
    tenantClaim: "tenantId",
  })
  getSummary(@Query() query: ListOrdersQueryDto) {
    return this.ordersService.buildSummary(query);
  }

  // Mutations pass through to NestJS and trigger immediate cache invalidation + RYOW
  @Post(":id/pay")
  @EdgeInvalidate(["orders"])
  markPaid(@Param("id") id: string) {
    return this.ordersService.markPaid(id);
  }

  // Explicitly keep streaming/custom endpoints untouched
  @Get("events")
  @EdgeBypass()
  streamEvents() {}
}
```

### 3. Initialize, inspect, compile, and run

```bash
# 1. Generate ferrum.config.json
npx ferrum-edge init

# 2. Check Node, binary resolution, and environment
npx ferrum-edge doctor

# 3. Inspect how each NestJS route is classified
npx ferrum-edge inspect --tsconfig ./tsconfig.json

# 4. Compile signed dist/ferrum.manifest.json
npx ferrum-edge compile --tsconfig ./tsconfig.json --out ./dist/ferrum.manifest.json

# 5. Start FerrumEdge in front of your NestJS server (e.g. Nest on :3001, Edge on :3000)
npx ferrum-edge start --config ./ferrum.config.json --manifest ./dist/ferrum.manifest.json
```

---

## How Route Modes Work

| Mode | Trigger | Behavior |
| :--- | :--- | :--- |
| **`COMPILED_DIRECT`** | Pure `GET` Drizzle query (+ optional `@EdgeDirect`) | Validates `params`/`query` with NestJS `ValidationPipe` error parity, executes `LEFT JOIN LATERAL` SQL directly in Rust, enforces `tenantColumn`. |
| **`EDGE_CACHED_PROXY`** | `GET` with `@EdgeCache(...)` | Serves cached responses from lock-free `moka` memory (`ETag`/`304`, SWR, RYOW protection), invalidated via Postgres CDC or `@EdgeInvalidate`. |
| **`PASS_THROUGH`** | Mutations, `@EdgeBypass()`, or imperative logic | Streams HTTP/WebSocket/SSE traffic transparently to NestJS with W3C `traceparent` propagation. |

### Rollout Safety: Shadow & Canary Modes

Before sending production traffic to a compiled route, validate contract parity with `shadow: true` or gradual percentage rollouts:

```ts
@EdgeDirect({ tenantColumn: "tenant_id", shadow: true, canaryPercent: 10 })
```

---

## Configuration & PostgreSQL Setup

`ferrum.config.json` (generated by `ferrum-edge init`):

```json
{
  "instance_id": "pod-edge-01",
  "listen_addr": "0.0.0.0:3000",
  "upstream_url": "http://127.0.0.1:3001",
  "manifest_path": "./dist/ferrum.manifest.json",
  "cache_max_bytes": 268435456,
  "ryow_window_ms": 1500,
  "shutdown_drain_secs": 10,
  "postgres": {
    "dsn": "postgres://postgres:postgres@db.example.com:5432/app",
    "max_connections": 32,
    "ssl_mode": "verify-full",
    "ca_pem_path": "/etc/ssl/certs/pg-ca.crt"
  },
  "cdc": {
    "enabled": true,
    "dsn": "postgres://postgres:postgres@db.example.com:5432/app",
    "publication_name": "ferrum_pub",
    "slot_name": "ferrum_slot",
    "per_replica_slot": true,
    "drop_slot_on_shutdown": true,
    "ssl_mode": "verify-full",
    "ca_pem_path": "/etc/ssl/certs/pg-ca.crt"
  },
  "redis": {
    "url": "redis://127.0.0.1:6379",
    "key_prefix": "ferrum",
    "l2_cache_enabled": true,
    "distributed_rate_limit": true,
    "op_timeout_ms": 150
  }
}
```

- **With Postgres CDC enabled:** set `wal_level = logical` on PostgreSQL so `pgoutput` invalidates affected tenant cache keys in real time even when external workers update rows.
- **Multi-Replica GA Mode:** set `"cdc": { "per_replica_slot": true }` so each replica uses an isolated PostgreSQL-safe replication slot (dropped cleanly on `SIGTERM`), pass secrets via environment (`FERRUM_RYOW_SECRET`, `FERRUM_POSTGRES_DSN`, `FERRUM_CDC_DSN`, `FERRUM_REDIS_URL`, `FERRUM_JWT_SECRET`), and add `"redis"` for shared L2 cache (versioned by table/tenant epochs), cross-replica Pub/Sub L1 invalidation, automatic cross-replica RYOW, and distributed GCRA rate limiting with safe local fallback if Redis drops.
- **Without CDC:** set `"cdc": { "enabled": false }` and rely on `@EdgeInvalidate([...])` + `ttlMs`/`swrMs`—zero Postgres WAL configuration needed.
- **Observability:** `GET /_ferrum/health` (JSON status including `dbConnected`, `cdcConnected`, `redisConnected`, `instanceId`) and `GET /_ferrum/metrics` (Prometheus exposition), plus atomic manifest reload via `SIGHUP` and graceful drain on `SIGTERM`.

---

## Monorepo Layout

| Path | Description |
| :--- | :--- |
| [`crates/ferrum-core`](crates/ferrum-core) | `EdgeConfig`, `FerrumManifest` v1.0 IR, canonical SHA-256 verification, NestJS error types |
| [`crates/ferrum-auth`](crates/ferrum-auth) | JWT (`HS256`, PEM, `JWKS` auto-refresh) and lock-free GCRA rate limiter |
| [`crates/ferrum-pool`](crates/ferrum-pool) | `deadpool-postgres` connection pool (`rustls` TLS + health checks) |
| [`crates/ferrum-cache`](crates/ferrum-cache) | `moka` byte-bounded L1 cache, epoch-guarded indexes, SWR, ETag, `RyowTracker`, optional Redis L2/PubSub/rate-limit coordinator |
| [`crates/ferrum-cdc`](crates/ferrum-cdc) | `pgwire-replication` client + `pgoutput` binary decoder |
| [`crates/ferrum-query`](crates/ferrum-query) | Native input validator + SQL compiler (`LEFT JOIN LATERAL` anti-N+1) |
| [`crates/ferrum-proxy`](crates/ferrum-proxy) | Axum/Hyper edge router, proxy, shadow runner, canary routing, Prometheus metrics |
| [`crates/ferrum-bin`](crates/ferrum-bin) | Unified CLI/daemon binary (`ferrum-edge`) |
| [`packages/core`](packages/core) | Platform binary resolver and canonical manifest signer |
| [`packages/nestjs`](packages/nestjs) | `FerrumEdgeModule` and `@EdgeCache`, `@EdgeInvalidate`, `@EdgeDirect`, `@EdgeBypass` |
| [`packages/adapter-drizzle`](packages/adapter-drizzle) | TypeScript AST analyzer for NestJS controllers, `class-validator`, and Drizzle schemas |
| [`packages/cli`](packages/cli) | `@ferrum-edge/cli` (`init`, `doctor`, `inspect`, `compile`, `start`) |
| [`examples/nestjs-drizzle-app`](examples/nestjs-drizzle-app) | Complete NestJS 11 + Drizzle + Postgres 16 demo & benchmark |
| [`tests/integration`](tests/integration) | End-to-end integration tests against Docker PostgreSQL 16 (`wal_level=logical`) |

---

## Development & Verification

```bash
# Rust tests, release binary & lints
cargo clippy --workspace -- -D warnings
cargo test --workspace
cargo build --release -p ferrum-bin

# TypeScript build, typecheck & unit tests
pnpm install
pnpm build
pnpm typecheck
pnpm -r --filter './packages/*' --filter '!./packages/platforms/*' test

# Live PostgreSQL 16 E2E suite & NestJS+Drizzle benchmark (requires Docker)
node scripts/stage-platform-pkg.mjs darwin-arm64 target/release/ferrum-edge
pnpm --filter @ferrum-edge/integration-tests test
pnpm --filter @ferrum-edge/example-nestjs-drizzle bench
```

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE).
