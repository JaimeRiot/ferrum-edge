import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { createHmac } from "node:crypto";
import { createServer, type Server } from "node:http";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Pool } from "pg";
import { buildSignedManifest, resolveFerrumBinary, type RouteSpec } from "@ferrum-edge/core";

function signHs256(payload: Record<string, unknown>, secret: string): string {
  const header = Buffer.from(JSON.stringify({ alg: "HS256", typ: "JWT" })).toString("base64url");
  const body = Buffer.from(JSON.stringify(payload)).toString("base64url");
  const sig = createHmac("sha256", secret).update(`${header}.${body}`).digest("base64url");
  return `${header}.${body}.${sig}`;
}

async function waitForHealth(
  url: string,
  predicate: (body: Record<string, unknown>) => boolean,
  timeoutMs = 20_000,
): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    try {
      const res = await fetch(url);
      if (res.ok) {
        const json = (await res.json()) as Record<string, unknown>;
        if (predicate(json)) return;
      }
    } catch {
      // retry
    }
    await new Promise((r) => setTimeout(r, 150));
  }
  throw new Error(`Timed out waiting for health condition on ${url}`);
}

describe("Production Hardening Audit: Isolation, Failure Resilience, CDC & Sustained Load", () => {
  const containerName = `ferrum-hardening-pg-${process.pid}`;
  const pgPort = 55436;
  const upstreamPort = 37001;
  const edgePort = 37000;
  const dsn = `postgres://postgres:postgres@127.0.0.1:${pgPort}/ferrum_hardening`;
  const jwtSecret = "hardening-jwt-secret";

  let pgClient: Pool;
  let upstreamServer: Server;
  let upstreamAlive = true;
  let ferrumProc: ChildProcess;
  let tmpDir: string;

  async function startUpstream() {
    upstreamServer = createServer(async (req, res) => {
      if (!upstreamAlive) {
        res.destroy();
        return;
      }
      if (req.url === "/api/user-profile") {
        const auth = req.headers.authorization ?? "";
        const token = auth.replace(/^Bearer\s+/i, "");
        const payload = JSON.parse(Buffer.from(token.split(".")[1], "base64url").toString("utf8"));
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ user: payload.sub }));
        return;
      }
      if (req.url?.startsWith("/api/orders/summary")) {
        const { rows } = await pgClient.query(
          "SELECT id, status, total FROM orders WHERE tenant_id = 'tenant-a' ORDER BY id LIMIT 25",
        );
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ items: rows }));
        return;
      }
      if (req.method === "POST" && req.url?.startsWith("/api/orders/")) {
        const id = req.url.split("/")[3];
        await pgClient.query("UPDATE orders SET total = total + 1 WHERE id = $1", [id]);
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ updated: id }));
        return;
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: true }));
    });
    await new Promise<void>((r) => upstreamServer.listen(upstreamPort, "127.0.0.1", r));
  }

  beforeAll(async () => {
    tmpDir = mkdtempSync(join(tmpdir(), "ferrum-hardening-"));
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
        "POSTGRES_DB=ferrum_hardening",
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
      { stdio: "ignore" },
    );

    for (let i = 0; i < 40; i++) {
      try {
        pgClient = new Pool({ connectionString: dsn, max: 16 });
        await pgClient.query("SELECT 1");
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
      ALTER TABLE orders REPLICA IDENTITY FULL;
      INSERT INTO orders (id, tenant_id, status, total)
      SELECT 'ord-' || g, 'tenant-a', 'pending', g * 10
      FROM generate_series(1, 20) g;
    `);

    await startUpstream();

    const routes: RouteSpec[] = [
      {
        id: "ProfileController.me",
        method: "GET",
        path_pattern: "/api/user-profile",
        mode: "EDGE_CACHED_PROXY",
        // Deliberately omit tenant_claim & scope_by_user to verify fail-safe per-user isolation
        auth: { required: true, required_roles: [] },
        cache_policy: {
          ttl_ms: 30_000,
          depends_on_tables: [],
        },
      },
      {
        id: "OrdersController.summary",
        method: "GET",
        path_pattern: "/api/orders/summary",
        mode: "EDGE_CACHED_PROXY",
        auth: { required: true, required_roles: [] },
        cache_policy: {
          ttl_ms: 30_000,
          depends_on_tables: ["orders"],
          tenant_claim: "tenantId",
        },
      },
      {
        id: "OrdersController.direct",
        method: "GET",
        path_pattern: "/api/direct/orders/:id",
        mode: "COMPILED_DIRECT",
        auth: { required: true, required_roles: [] },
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
        },
      },
      {
        id: "OrdersController.mutate",
        method: "POST",
        path_pattern: "/api/orders/:id/bump",
        mode: "PASS_THROUGH",
        auth: { required: true, required_roles: [] },
        invalidate_tables: ["orders"],
      },
    ];

    const manifestPath = join(tmpDir, "ferrum.manifest.json");
    const configPath = join(tmpDir, "ferrum.config.json");
    writeFileSync(manifestPath, JSON.stringify(buildSignedManifest(routes)));
    writeFileSync(
      configPath,
      JSON.stringify({
        listen_addr: `127.0.0.1:${edgePort}`,
        upstream_url: `http://127.0.0.1:${upstreamPort}`,
        manifest_path: manifestPath,
        cache_max_bytes: 2 * 1024 * 1024,
        ryow_window_ms: 500,
        postgres: { dsn, max_connections: 20 },
        cdc: {
          enabled: true,
          dsn,
          publication_name: "ferrum_hardening_pub",
          slot_name: "ferrum_hardening_slot",
          reconnect_base_ms: 150,
          reconnect_max_ms: 1000,
        },
        auth: { hs256_secret: jwtSecret, tenant_claim: "tenantId", subject_claim: "sub" },
      }),
    );

    const bin = resolveFerrumBinary(resolve(import.meta.dirname, "../.."));
    ferrumProc = spawn(bin, ["start", "--config", configPath], { stdio: "inherit" });
    await waitForHealth(
      `http://127.0.0.1:${edgePort}/_ferrum/health`,
      (b) => b.status === "ok" && b.cdcConnected === true,
    );
  }, 60_000);

  afterAll(async () => {
    ferrumProc?.kill("SIGTERM");
    upstreamServer?.close();
    await pgClient?.end().catch(() => {});
    try {
      execFileSync("docker", ["rm", "-f", containerName], { stdio: "ignore" });
    } catch {
      // ignore
    }
    if (tmpDir) rmSync(tmpDir, { recursive: true, force: true });
  });

  it("isolates authenticated users even when tenant_claim and scope_by_user are omitted", async () => {
    const alice = signHs256({ sub: "alice", exp: Math.floor(Date.now() / 1000) + 300 }, jwtSecret);
    const bob = signHs256({ sub: "bob", exp: Math.floor(Date.now() / 1000) + 300 }, jwtSecret);

    const a1 = await fetch(`http://127.0.0.1:${edgePort}/api/user-profile`, {
      headers: { Authorization: `Bearer ${alice}` },
    });
    expect(a1.headers.get("x-ferrum-cache")).toBe("MISS");
    expect(await a1.json()).toEqual({ user: "alice" });

    // Bob MUST NOT receive Alice's cached payload
    const b1 = await fetch(`http://127.0.0.1:${edgePort}/api/user-profile`, {
      headers: { Authorization: `Bearer ${bob}` },
    });
    expect(b1.headers.get("x-ferrum-cache")).toBe("MISS");
    expect(await b1.json()).toEqual({ user: "bob" });

    // Alice hit stays isolated
    const a2 = await fetch(`http://127.0.0.1:${edgePort}/api/user-profile`, {
      headers: { Authorization: `Bearer ${alice}` },
    });
    expect(a2.headers.get("x-ferrum-cache")).toBe("HIT");
    expect(await a2.json()).toEqual({ user: "alice" });
  });

  it("bypasses cache safely when CDC disconnects and recovers cleanly on reconnect", async () => {
    const token = signHs256(
      { sub: "cdc-tester", tenantId: "tenant-a", exp: Math.floor(Date.now() / 1000) + 300 },
      jwtSecret,
    );

    // Warm cache while CDC is healthy
    const warm = await fetch(`http://127.0.0.1:${edgePort}/api/orders/summary`, {
      headers: { Authorization: `Bearer ${token}` },
    });
    expect(warm.headers.get("x-ferrum-cache")).toBe("MISS");
    const hit = await fetch(`http://127.0.0.1:${edgePort}/api/orders/summary`, {
      headers: { Authorization: `Bearer ${token}` },
    });
    expect(hit.headers.get("x-ferrum-cache")).toBe("HIT");

    // Kill the PostgreSQL replication backend PID to simulate mid-flight CDC drop
    await pgClient.query(
      "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = 'ferrum_hardening_slot' AND active_pid IS NOT NULL",
    );

    // Mutate DB while CDC may be reconnecting; cache must never serve stale data
    await pgClient.query("UPDATE orders SET status = 'cdc-recovered' WHERE id = 'ord-1'");

    // Wait for CDC to automatically reconnect
    await waitForHealth(
      `http://127.0.0.1:${edgePort}/_ferrum/health`,
      (b) => b.cdcConnected === true,
    );

    const afterReconnect = await fetch(`http://127.0.0.1:${edgePort}/api/orders/summary`, {
      headers: { Authorization: `Bearer ${token}` },
    });
    const body = (await afterReconnect.json()) as { items: Array<{ id: string; status: string }> };
    expect(body.items.find((x) => x.id === "ord-1")?.status).toBe("cdc-recovered");
  });

  it("survives Node upstream outage for compiled-direct routes and recovers cleanly", async () => {
    const token = signHs256(
      { sub: "outage-tester", tenantId: "tenant-a", exp: Math.floor(Date.now() / 1000) + 300 },
      jwtSecret,
    );

    // Close NestJS upstream completely
    await new Promise<void>((r) => upstreamServer.close(() => r()));

    // COMPILED_DIRECT keeps serving 200 OK straight from Rust + Postgres
    const directRes = await fetch(`http://127.0.0.1:${edgePort}/api/direct/orders/ord-1`, {
      headers: { Authorization: `Bearer ${token}` },
    });
    expect(directRes.status).toBe(200);
    expect(directRes.headers.get("x-ferrum-mode")).toBe("compiled-direct");

    // PASS_THROUGH returns clean 502 Bad Gateway NestJS shape without crashing FerrumEdge
    const passRes = await fetch(`http://127.0.0.1:${edgePort}/api/orders/ord-1/bump`, {
      method: "POST",
      headers: { Authorization: `Bearer ${token}` },
    });
    expect(passRes.status).toBe(502);
    const errJson = (await passRes.json()) as { statusCode: number; error: string };
    expect(errJson.statusCode).toBe(502);
    expect(errJson.error).toBe("Bad Gateway");

    // Restart upstream for sustained load test
    await startUpstream();
  });

  it("completes sustained 6,000-request mixed concurrent load with zero 5xx and consistent CDC parity", async () => {
    const token = signHs256(
      { sub: "load-user", tenantId: "tenant-a", exp: Math.floor(Date.now() / 1000) + 600 },
      jwtSecret,
    );
    const totalRequests = 6000;
    const concurrency = 32;
    let next = 0;
    let errors = 0;

    async function worker() {
      while (true) {
        const idx = next++;
        if (idx >= totalRequests) break;
        const mod = idx % 20;
        let res: Response;
        if (mod === 0) {
          // 5% mutations triggering live Postgres updates + CDC + RYOW
          res = await fetch(`http://127.0.0.1:${edgePort}/api/orders/ord-2/bump`, {
            method: "POST",
            headers: { Authorization: `Bearer ${token}` },
          });
        } else if (mod % 2 === 0) {
          res = await fetch(`http://127.0.0.1:${edgePort}/api/orders/summary`, {
            headers: { Authorization: `Bearer ${token}` },
          });
        } else {
          res = await fetch(`http://127.0.0.1:${edgePort}/api/direct/orders/ord-2`, {
            headers: { Authorization: `Bearer ${token}` },
          });
        }
        await res.arrayBuffer();
        if (res.status >= 500 || !res.ok) {
          errors++;
        }
      }
    }

    const t0 = performance.now();
    await Promise.all(Array.from({ length: concurrency }, () => worker()));
    const elapsedSec = (performance.now() - t0) / 1000;
    expect(errors).toBe(0);

    // Wait past RYOW window and verify cached summary matches Postgres truth (ord-2 bumped 300 times)
    await new Promise((r) => setTimeout(r, 700));
    const dbTruth = await pgClient.query("SELECT total FROM orders WHERE id = 'ord-2'");
    const expectedTotal = dbTruth.rows[0].total;

    const directCheck = await (
      await fetch(`http://127.0.0.1:${edgePort}/api/direct/orders/ord-2`, {
        headers: { Authorization: `Bearer ${token}` },
      })
    ).json();
    expect(directCheck.total).toBe(expectedTotal);

    const summaryCheck = await (
      await fetch(`http://127.0.0.1:${edgePort}/api/orders/summary`, {
        headers: { Authorization: `Bearer ${token}` },
      })
    ).json();
    const ord2Summary = summaryCheck.items.find((x: { id: string }) => x.id === "ord-2");
    expect(ord2Summary.total).toBe(expectedTotal);

    console.log(
      `Sustained mixed load: ${totalRequests} reqs in ${elapsedSec.toFixed(2)}s (${Math.round(
        totalRequests / elapsedSec,
      )} RPS, 0 errors, final ord-2 total=${expectedTotal})`,
    );
  });
});
