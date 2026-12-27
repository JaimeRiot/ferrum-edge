import { execFileSync, spawn, ChildProcess } from "node:child_process";
import { createHmac } from "node:crypto";
import { createServer, Server } from "node:http";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Client } from "pg";
import { WebSocketServer } from "ws";
import { buildSignedManifest, resolveFerrumBinary, RouteSpec } from "@ferrum-edge/core";

function signHs256(payload: Record<string, unknown>, secret: string): string {
  const header = Buffer.from(JSON.stringify({ alg: "HS256", typ: "JWT" })).toString("base64url");
  const body = Buffer.from(JSON.stringify(payload)).toString("base64url");
  const sig = createHmac("sha256", secret).update(`${header}.${body}`).digest("base64url");
  return `${header}.${body}.${sig}`;
}

async function waitForUrl(url: string, timeoutMs = 15_000): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    try {
      const res = await fetch(url);
      if (res.ok) return;
    } catch {
      // retry
    }
    await new Promise((r) => setTimeout(r, 150));
  }
  throw new Error(`Timed out waiting for ${url}`);
}

describe("FerrumEdge End-to-End Integration (Real PostgreSQL + CDC + Direct SQL)", () => {
  const containerName = `ferrum-pg-test-${process.pid}`;
  const pgPort = 55432;
  const upstreamPort = 34001;
  const edgePort = 34000;
  const dsn = `postgres://postgres:postgres@127.0.0.1:${pgPort}/ferrum_test`;
  const jwtSecret = "integration-jwt-secret";

  let pgClient: Client;
  let upstreamServer: Server;
  let wss: WebSocketServer;
  let upstreamCalls = 0;
  let ferrumProc: ChildProcess;
  let tmpDir: string;

  beforeAll(async () => {
    tmpDir = mkdtempSync(join(tmpdir(), "ferrum-e2e-"));

    // Start PostgreSQL 16 with wal_level=logical for real pgoutput CDC
    execFileSync(
      "docker",
      [
        "run",
        "-d",
        "--rm",
        "--name",
        containerName,
        "-e",
        "POSTGRES_PASSWORD=postgres",
        "-e",
        "POSTGRES_DB=ferrum_test",
        "-p",
        `${pgPort}:5432`,
        "postgres:16-alpine",
        "postgres",
        "-c",
        "wal_level=logical",
        "-c",
        "max_replication_slots=4",
        "-c",
        "max_wal_senders=4",
      ],
      { stdio: "inherit" },
    );

    // Wait for Postgres readiness
    for (let i = 0; i < 40; i++) {
      try {
        pgClient = new Client({ connectionString: dsn });
        await pgClient.connect();
        break;
      } catch {
        await new Promise((r) => setTimeout(r, 300));
      }
    }

    await pgClient.query(`
      CREATE TABLE orders (
        id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        status TEXT NOT NULL,
        total INTEGER NOT NULL
      );
      CREATE TABLE order_items (
        id TEXT PRIMARY KEY,
        order_id TEXT NOT NULL REFERENCES orders(id),
        sku TEXT NOT NULL
      );
      ALTER TABLE orders REPLICA IDENTITY FULL;
      INSERT INTO orders (id, tenant_id, status, total) VALUES
        ('ord-1', 'tenant-a', 'pending', 100),
        ('ord-empty', 'tenant-a', 'draft', 0),
        ('ord-2', 'tenant-b', 'paid', 250);
      INSERT INTO order_items (id, order_id, sku) VALUES
        ('itm-1', 'ord-1', 'SKU-A'),
        ('itm-2', 'ord-1', 'SKU-B'),
        ('itm-3', 'ord-2', 'SKU-C');
    `);

    // Start simulated NestJS upstream server
    upstreamServer = createServer(async (req, res) => {
      upstreamCalls++;
      if (req.url?.startsWith("/api/cached-orders")) {
        const auth = req.headers.authorization ?? "";
        const token = auth.replace(/^Bearer\s+/i, "");
        const payload = JSON.parse(Buffer.from(token.split(".")[1], "base64url").toString("utf8"));
        const { rows } = await pgClient.query(
          "SELECT id, tenant_id, status, total FROM orders WHERE tenant_id = $1 ORDER BY id",
          [payload.tenantId],
        );
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify(rows));
        return;
      }
      if (req.url?.startsWith("/api/shadow/orders/")) {
        const orderId = req.url.split("/").pop() ?? "";
        const { rows } = await pgClient.query(
          "SELECT id, status, total FROM orders WHERE id = $1 AND tenant_id = $2",
          [orderId, "tenant-a"],
        );
        const { rows: items } = await pgClient.query(
          "SELECT sku FROM order_items WHERE order_id = $1 ORDER BY sku ASC",
          [orderId],
        );
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ ...rows[0], items }));
        return;
      }
      if (req.url === "/api/custom-guard") {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ apiKeyHeader: req.headers["x-api-key"] ?? null }));
        return;
      }
      if (req.url === "/api/fallback-broken") {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ recoveredByNest: true }));
        return;
      }
      if (req.url === "/api/events") {
        res.writeHead(200, {
          "content-type": "text/event-stream",
          "cache-control": "no-cache",
        });
        res.write("data: hello\n\n");
        res.end("data: world\n\n");
        return;
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ upstream: true, path: req.url }));
    });
    wss = new WebSocketServer({ server: upstreamServer, path: "/ws" });
    wss.on("connection", (socket) => {
      socket.on("message", (data) => socket.send(`echo:${data.toString()}`));
    });
    await new Promise<void>((res) => upstreamServer.listen(upstreamPort, "127.0.0.1", res));

    // Build signed manifest crossing TS -> Rust integrity check
    const routes: RouteSpec[] = [
      {
        id: "OrdersController.cachedList",
        method: "GET",
        path_pattern: "/api/cached-orders",
        mode: "EDGE_CACHED_PROXY",
        auth: { required: true, required_roles: [], rate_limit_rps: 50, rate_limit_burst: 50 },
        cache_policy: {
          ttl_ms: 30_000,
          swr_ms: 5_000,
          vary_headers: [],
          vary_claims: ["tenantId"],
          depends_on_tables: ["orders"],
          scope_by_user: false,
          tenant_claim: "tenantId",
        },
        invalidate_tables: [],
        validation_ir: null,
        query_ir: null,
        rollout: { shadow: false, canary_percent: 100 },
        reason: null,
      },
      {
        id: "OrdersController.directDetail",
        method: "GET",
        path_pattern: "/api/direct/orders/:id",
        mode: "COMPILED_DIRECT",
        auth: { required: true, required_roles: [] },
        cache_policy: null,
        invalidate_tables: [],
        validation_ir: {
          params: [{ name: "id", field_type: "string", required: true, min_len: 3 }],
          query: [],
        },
        query_ir: {
          root_table: "orders",
          single: true,
          tenant_column: "tenant_id",
          columns: [
            { db_column: "id", json_key: "id", pg_type: "text" },
            { db_column: "status", json_key: "status", pg_type: "text" },
            { db_column: "total", json_key: "total", pg_type: "integer" },
          ],
          filters: [{ column: "id", op: "eq", value: { kind: "param", name: "id" } }],
          relations: [
            {
              json_key: "items",
              target_table: "order_items",
              relation_type: "many",
              local_column: "id",
              foreign_column: "order_id",
              columns: [{ db_column: "sku", json_key: "sku", pg_type: "text" }],
              order_by: [{ column: "sku", direction: "ASC" }],
            },
          ],
        },
        rollout: { shadow: false, canary_percent: 100 },
        reason: null,
      },
      {
        id: "OrdersController.shadowDetail",
        method: "GET",
        path_pattern: "/api/shadow/orders/:id",
        mode: "COMPILED_DIRECT",
        auth: { required: true, required_roles: [] },
        cache_policy: null,
        invalidate_tables: [],
        validation_ir: {
          params: [{ name: "id", field_type: "string", required: true, min_len: 3 }],
          query: [],
        },
        query_ir: {
          root_table: "orders",
          single: true,
          tenant_column: "tenant_id",
          columns: [
            { db_column: "id", json_key: "id", pg_type: "text" },
            { db_column: "status", json_key: "status", pg_type: "text" },
            { db_column: "total", json_key: "total", pg_type: "integer" },
          ],
          filters: [{ column: "id", op: "eq", value: { kind: "param", name: "id" } }],
          relations: [
            {
              json_key: "items",
              target_table: "order_items",
              relation_type: "many",
              local_column: "id",
              foreign_column: "order_id",
              columns: [{ db_column: "sku", json_key: "sku", pg_type: "text" }],
              order_by: [{ column: "sku", direction: "ASC" }],
            },
          ],
        },
        rollout: { shadow: true, canary_percent: null },
        reason: null,
      },
      {
        id: "OrdersController.customGuardPassThrough",
        method: "GET",
        path_pattern: "/api/custom-guard",
        mode: "PASS_THROUGH",
        auth: { required: true, required_roles: [] },
        cache_policy: null,
        invalidate_tables: [],
        validation_ir: null,
        query_ir: null,
        rollout: { shadow: false, canary_percent: null },
        reason: null,
      },
      {
        id: "OrdersController.brokenCompiledFallback",
        method: "GET",
        path_pattern: "/api/fallback-broken",
        mode: "COMPILED_DIRECT",
        auth: { required: false, required_roles: [] },
        cache_policy: null,
        invalidate_tables: [],
        validation_ir: null,
        query_ir: {
          root_table: "non_existent_table_for_fallback_test",
          single: true,
          columns: [{ db_column: "id", json_key: "id", pg_type: "text" }],
        },
        rollout: { shadow: false, canary_percent: null },
        reason: null,
      },
      {
        id: "OrdersController.directCachedDetail",
        method: "GET",
        path_pattern: "/api/direct-cached/orders/:id",
        mode: "COMPILED_DIRECT",
        auth: { required: true, required_roles: [] },
        cache_policy: {
          ttl_ms: 30_000,
          depends_on_tables: ["orders"],
          tenant_claim: "tenantId",
        },
        invalidate_tables: [],
        validation_ir: {
          params: [{ name: "id", field_type: "string", required: true, min_len: 3 }],
          query: [],
        },
        query_ir: {
          root_table: "orders",
          single: true,
          tenant_column: "tenant_id",
          columns: [
            { db_column: "id", json_key: "id", pg_type: "text" },
            { db_column: "status", json_key: "status", pg_type: "text" },
            { db_column: "total", json_key: "total", pg_type: "integer" },
          ],
          filters: [{ column: "id", op: "eq", value: { kind: "param", name: "id" } }],
          relations: [
            {
              json_key: "items",
              target_table: "order_items",
              relation_type: "many",
              local_column: "id",
              foreign_column: "order_id",
              columns: [{ db_column: "sku", json_key: "sku", pg_type: "text" }],
              order_by: [{ column: "sku", direction: "ASC" }],
            },
          ],
        },
        rollout: { shadow: false, canary_percent: null },
        reason: null,
      },
      {
        id: "OrdersController.updateOrder",
        method: "POST",
        path_pattern: "/api/orders/touch",
        mode: "PASS_THROUGH",
        auth: { required: true, required_roles: [], rate_limit_rps: 2, rate_limit_burst: 3 },
        cache_policy: null,
        invalidate_tables: ["orders"],
        validation_ir: null,
        query_ir: null,
        rollout: { shadow: false, canary_percent: 100 },
        reason: null,
      },
    ];

    const manifest = buildSignedManifest(routes);
    const manifestPath = join(tmpDir, "ferrum.manifest.json");
    const configPath = join(tmpDir, "ferrum.config.json");
    writeFileSync(manifestPath, JSON.stringify(manifest, null, 2));
    writeFileSync(
      configPath,
      JSON.stringify({
        listen_addr: `127.0.0.1:${edgePort}`,
        upstream_url: `http://127.0.0.1:${upstreamPort}`,
        manifest_path: manifestPath,
        postgres: { dsn, max_connections: 10 },
        cdc: { enabled: true, dsn, publication_name: "ferrum_pub", slot_name: "ferrum_slot" },
        auth: { hs256_secret: jwtSecret, tenant_claim: "tenantId", subject_claim: "sub" },
      }),
    );

    const bin = resolveFerrumBinary(resolve(import.meta.dirname, "../.."));
    // Verify cross-language manifest signature via Rust CLI before launch
    execFileSync(bin, ["verify-manifest", "--manifest", manifestPath], { stdio: "inherit" });

    ferrumProc = spawn(bin, ["start", "--config", configPath], { stdio: "inherit" });
    await waitForUrl(`http://127.0.0.1:${edgePort}/_ferrum/health`);
  }, 60_000);

  afterAll(async () => {
    ferrumProc?.kill("SIGTERM");
    wss?.close();
    upstreamServer?.close();
    await pgClient?.end().catch(() => {});
    try {
      execFileSync("docker", ["rm", "-f", containerName], { stdio: "ignore" });
    } catch {
      // ignore
    }
    if (tmpDir) rmSync(tmpDir, { recursive: true, force: true });
  });

  it("enforces edge JWT, caches multi-tenant responses, and invalidates via live Postgres CDC", async () => {
    const tokenA = signHs256({ sub: "user-a", tenantId: "tenant-a", exp: Math.floor(Date.now() / 1000) + 300 }, jwtSecret);
    const tokenB = signHs256({ sub: "user-b", tenantId: "tenant-b", exp: Math.floor(Date.now() / 1000) + 300 }, jwtSecret);

    // 1. Unauthenticated rejected at edge without hitting upstream
    const unauth = await fetch(`http://127.0.0.1:${edgePort}/api/cached-orders`);
    expect(unauth.status).toBe(401);

    // 2. First call for tenant A -> MISS (hits upstream once)
    const callsBefore = upstreamCalls;
    const r1 = await fetch(`http://127.0.0.1:${edgePort}/api/cached-orders`, {
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    expect(r1.status).toBe(200);
    expect(r1.headers.get("x-ferrum-cache")).toBe("MISS");
    expect(await r1.json()).toEqual([
      { id: "ord-1", tenant_id: "tenant-a", status: "pending", total: 100 },
      { id: "ord-empty", tenant_id: "tenant-a", status: "draft", total: 0 },
    ]);
    expect(upstreamCalls).toBe(callsBefore + 1);

    // 3. Second call for tenant A -> HIT (zero upstream call)
    const r2 = await fetch(`http://127.0.0.1:${edgePort}/api/cached-orders`, {
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    expect(r2.headers.get("x-ferrum-cache")).toBe("HIT");
    expect(upstreamCalls).toBe(callsBefore + 1);

    // 4. Tenant B stays isolated -> MISS & gets tenant-b data
    const rB = await fetch(`http://127.0.0.1:${edgePort}/api/cached-orders`, {
      headers: { Authorization: `Bearer ${tokenB}` },
    });
    expect(rB.headers.get("x-ferrum-cache")).toBe("MISS");
    expect(await rB.json()).toEqual([{ id: "ord-2", tenant_id: "tenant-b", status: "paid", total: 250 }]);

    // 5. Mutate tenant-a row directly in PostgreSQL -> CDC pgoutput invalidates tenant-a cache ONLY
    await pgClient.query("UPDATE orders SET status = 'shipped' WHERE id = 'ord-1'");
    // Wait briefly for WAL replication commit event
    let updatedStatus = "pending";
    for (let i = 0; i < 20; i++) {
      await new Promise((r) => setTimeout(r, 100));
      const check = await fetch(`http://127.0.0.1:${edgePort}/api/cached-orders`, {
        headers: { Authorization: `Bearer ${tokenA}` },
      });
      const body = (await check.json()) as Array<{ status: string }>;
      if (body[0]?.status === "shipped") {
        updatedStatus = "shipped";
        break;
      }
    }
    expect(updatedStatus).toBe("shipped");

    // Tenant B entry must STILL be HIT in cache!
    const rBHit = await fetch(`http://127.0.0.1:${edgePort}/api/cached-orders`, {
      headers: { Authorization: `Bearer ${tokenB}` },
    });
    expect(rBHit.headers.get("x-ferrum-cache")).toBe("HIT");
  });

  it("executes Phase 2 COMPILED_DIRECT anti-N+1 SQL queries with NestJS validation and tenant isolation", async () => {
    const tokenA = signHs256({ sub: "user-a", tenantId: "tenant-a", exp: Math.floor(Date.now() / 1000) + 300 }, jwtSecret);
    const callsBefore = upstreamCalls;

    // 1. Direct query fetches order + nested items in 1 SQL roundtrip without touching NestJS upstream
    const res = await fetch(`http://127.0.0.1:${edgePort}/api/direct/orders/ord-1`, {
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    expect(res.status).toBe(200);
    expect(res.headers.get("x-ferrum-mode")).toBe("compiled-direct");
    expect(await res.json()).toEqual({
      id: "ord-1",
      status: "shipped",
      total: 100,
      items: [{ sku: "SKU-A" }, { sku: "SKU-B" }],
    });
    expect(upstreamCalls).toBe(callsBefore);

    // 2. Cross-tenant access to ord-2 (belongs to tenant-b) returns 404 Not Found
    const crossTenant = await fetch(`http://127.0.0.1:${edgePort}/api/direct/orders/ord-2`, {
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    expect(crossTenant.status).toBe(404);

    // 3. Invalid param length returns exact NestJS 400 Bad Request format
    const invalid = await fetch(`http://127.0.0.1:${edgePort}/api/direct/orders/ab`, {
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    expect(invalid.status).toBe(400);
    const errBody = await invalid.json();
    expect(errBody.statusCode).toBe(400);
    expect(errBody.error).toBe("Bad Request");
  });

  it("enforces GCRA rate limiting and mints RYOW token on mutation", async () => {
    const tokenA = signHs256({ sub: "user-rl", tenantId: "tenant-a", exp: Math.floor(Date.now() / 1000) + 300 }, jwtSecret);
    let saw429 = false;
    for (let i = 0; i < 5; i++) {
      const res = await fetch(`http://127.0.0.1:${edgePort}/api/orders/touch`, {
        method: "POST",
        headers: { Authorization: `Bearer ${tokenA}` },
      });
      if (i === 0) {
        expect(res.status).toBe(200);
        expect(res.headers.get("x-ferrum-ryow")).toBeTruthy();
      }
      if (res.status === 429) {
        saw429 = true;
        const body = await res.json();
        expect(body.statusCode).toBe(429);
        break;
      }
    }
    expect(saw429).toBe(true);
  });

  it("verifies live Shadow JSON parity in metrics and tunnels SSE + WebSocket pass-through", async () => {
    const tokenA = signHs256({ sub: "user-shadow", tenantId: "tenant-a", exp: Math.floor(Date.now() / 1000) + 300 }, jwtSecret);

    // 1. Live Shadow execution compares NestJS upstream body against Rust compiled SQL
    const shadowRes = await fetch(`http://127.0.0.1:${edgePort}/api/shadow/orders/ord-1`, {
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    expect(shadowRes.status).toBe(200);
    expect(shadowRes.headers.get("x-ferrum-mode")).toBe("shadow");

    let matchedMetric = false;
    for (let i = 0; i < 20; i++) {
      await new Promise((r) => setTimeout(r, 80));
      const metricsRes = await fetch(`http://127.0.0.1:${edgePort}/_ferrum/metrics`);
      const text = await metricsRes.text();
      if (text.includes('ferrum_shadow_matches_total{route="OrdersController.shadowDetail"} 1')) {
        matchedMetric = true;
        break;
      }
    }
    expect(matchedMetric).toBe(true);

    // 2. SSE streaming pass-through
    const sseRes = await fetch(`http://127.0.0.1:${edgePort}/api/events`);
    expect(sseRes.status).toBe(200);
    expect(await sseRes.text()).toContain("data: hello\n\ndata: world");

    // 3. WebSocket bidirectional tunnel pass-through
    const wsEcho = await new Promise<string>((resolveEcho, rejectEcho) => {
      const ws = new WebSocket(`ws://127.0.0.1:${edgePort}/ws`);
      ws.addEventListener("open", () => ws.send("ferrum-ping"));
      ws.addEventListener("message", (ev) => {
        resolveEcho(String(ev.data));
        ws.close();
      });
      ws.addEventListener("error", (err) => rejectEcho(err));
    });
    expect(wsEcho).toBe("echo:ferrum-ping");
  });

  it("guarantees safe fallback, zero Shadow upstream duplication, and distinct cached :id parity", async () => {
    const tokenA = signHs256({ sub: "user-safety", tenantId: "tenant-a", exp: Math.floor(Date.now() / 1000) + 300 }, jwtSecret);

    // 1. PASS_THROUGH route with @UseGuards (no Bearer JWT) must pass safely to NestJS
    const customGuardRes = await fetch(`http://127.0.0.1:${edgePort}/api/custom-guard`, {
      headers: { "x-api-key": "secret-key-123" },
    });
    expect(customGuardRes.status).toBe(200);
    expect(await customGuardRes.json()).toEqual({ apiKeyHeader: "secret-key-123" });

    // 2. COMPILED_DIRECT DB failure falls back cleanly to NestJS upstream (x-ferrum-mode: fallback-upstream)
    const fallbackRes = await fetch(`http://127.0.0.1:${edgePort}/api/fallback-broken`);
    expect(fallbackRes.status).toBe(200);
    expect(fallbackRes.headers.get("x-ferrum-mode")).toBe("fallback-upstream");
    expect(await fallbackRes.json()).toEqual({ recoveredByNest: true });

    const metricsAfterFallback = await (
      await fetch(`http://127.0.0.1:${edgePort}/_ferrum/metrics`)
    ).text();
    expect(metricsAfterFallback).toContain(
      'ferrum_fallback_total{route="OrdersController.brokenCompiledFallback"} 1',
    );

    // 3. Shadow never duplicates HTTP calls to NestJS upstream (3 requests -> exactly +3 upstreamCalls)
    const callsStart = upstreamCalls;
    for (let i = 0; i < 3; i++) {
      const r = await fetch(`http://127.0.0.1:${edgePort}/api/shadow/orders/ord-empty`, {
        headers: { Authorization: `Bearer ${tokenA}` },
      });
      expect(r.status).toBe(200);
      expect(await r.json()).toEqual({
        id: "ord-empty",
        status: "draft",
        total: 0,
        items: [],
      });
    }
    expect(upstreamCalls).toBe(callsStart + 3);

    // 4. Cached COMPILED_DIRECT routes isolate :id keys (ord-1 != ord-empty)
    const c1 = await fetch(`http://127.0.0.1:${edgePort}/api/direct-cached/orders/ord-1`, {
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    const cEmpty = await fetch(`http://127.0.0.1:${edgePort}/api/direct-cached/orders/ord-empty`, {
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    expect((await c1.json()).id).toBe("ord-1");
    expect((await cEmpty.json()).id).toBe("ord-empty");
  });
});
