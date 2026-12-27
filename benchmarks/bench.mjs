import { execFileSync, spawn } from "node:child_process";
import { createHmac } from "node:crypto";
import { createServer } from "node:http";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { Client, Pool } from "pg";
import { buildSignedManifest, resolveFerrumBinary } from "@ferrum-edge/core";

function signHs256(payload, secret) {
  const header = Buffer.from(JSON.stringify({ alg: "HS256", typ: "JWT" })).toString("base64url");
  const body = Buffer.from(JSON.stringify(payload)).toString("base64url");
  const sig = createHmac("sha256", secret).update(`${header}.${body}`).digest("base64url");
  return `${header}.${body}.${sig}`;
}

async function runLoad(url, token, concurrency, totalRequests) {
  let completed = 0;
  const latenciesMs = [];
  const startAll = performance.now();

  async function worker() {
    while (true) {
      const idx = completed++;
      if (idx >= totalRequests) break;
      const t0 = performance.now();
      const res = await fetch(url, { headers: { Authorization: `Bearer ${token}` } });
      await res.arrayBuffer();
      if (!res.ok) {
        throw new Error(`Unexpected status ${res.status} on ${url}`);
      }
      latenciesMs.push(performance.now() - t0);
    }
  }

  await Promise.all(Array.from({ length: concurrency }, () => worker()));
  const elapsedSec = (performance.now() - startAll) / 1000;
  latenciesMs.sort((a, b) => a - b);
  const p = (q) => latenciesMs[Math.min(latenciesMs.length - 1, Math.floor(latenciesMs.length * q))];
  return {
    rps: Math.round(totalRequests / elapsedSec),
    p50Ms: Number(p(0.5).toFixed(2)),
    p95Ms: Number(p(0.95).toFixed(2)),
    p99Ms: Number(p(0.99).toFixed(2)),
  };
}

async function main() {
  const containerName = `ferrum-bench-pg-${process.pid}`;
  const pgPort = 55433;
  const upstreamPort = 35001;
  const edgePort = 35000;
  const dsn = `postgres://postgres:postgres@127.0.0.1:${pgPort}/ferrum_bench`;
  const jwtSecret = "bench-secret";
  const tmpDir = mkdtempSync(join(tmpdir(), "ferrum-bench-"));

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
      "POSTGRES_DB=ferrum_bench",
      "-p",
      `${pgPort}:5432`,
      "postgres:16-alpine",
      "postgres",
      "-c",
      "wal_level=logical",
    ],
    { stdio: "ignore" },
  );

  const pool = new Pool({ connectionString: dsn, max: 20 });
  for (let i = 0; i < 40; i++) {
    try {
      const c = new Client({ connectionString: dsn });
      await c.connect();
      await c.end();
      break;
    } catch {
      await new Promise((r) => setTimeout(r, 300));
    }
  }

  await pool.query(`
    CREATE TABLE orders (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, status TEXT NOT NULL, total INTEGER NOT NULL);
    CREATE TABLE order_items (id TEXT PRIMARY KEY, order_id TEXT NOT NULL, sku TEXT NOT NULL);
    INSERT INTO orders VALUES ('ord-1', 't1', 'paid', 150), ('ord-2', 't1', 'pending', 90);
    INSERT INTO order_items SELECT 'itm-' || g, 'ord-1', 'SKU-' || g FROM generate_series(1, 10) g;
  `);

  // Simulated Node/NestJS + N+1 ORM pattern baseline
  const upstream = createServer(async (req, res) => {
    if (req.url === "/baseline/orders/ord-1") {
      const orderRes = await pool.query("SELECT id, status, total FROM orders WHERE id = $1 AND tenant_id = $2", [
        "ord-1",
        "t1",
      ]);
      const itemsRes = await pool.query("SELECT sku FROM order_items WHERE order_id = $1", ["ord-1"]);
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ...orderRes.rows[0], items: itemsRes.rows }));
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise((r) => upstream.listen(upstreamPort, "127.0.0.1", r));

  const routes = [
    {
      id: "bench.cached",
      method: "GET",
      path_pattern: "/baseline/orders/ord-1",
      mode: "EDGE_CACHED_PROXY",
      auth: { required: true },
      cache_policy: { ttl_ms: 30_000, depends_on_tables: ["orders", "order_items"], tenant_claim: "tenantId" },
    },
    {
      id: "bench.direct",
      method: "GET",
      path_pattern: "/direct/orders/:id",
      mode: "COMPILED_DIRECT",
      auth: { required: true },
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
          },
        ],
      },
    },
  ];

  const manifestPath = join(tmpDir, "manifest.json");
  const configPath = join(tmpDir, "config.json");
  writeFileSync(manifestPath, JSON.stringify(buildSignedManifest(routes)));
  writeFileSync(
    configPath,
    JSON.stringify({
      listen_addr: `127.0.0.1:${edgePort}`,
      upstream_url: `http://127.0.0.1:${upstreamPort}`,
      manifest_path: manifestPath,
      postgres: { dsn, max_connections: 20 },
      auth: { hs256_secret: jwtSecret, tenant_claim: "tenantId", subject_claim: "sub" },
    }),
  );

  const bin = resolveFerrumBinary(resolve(import.meta.dirname, ".."));
  const proc = spawn(bin, ["start", "--config", configPath], { stdio: "ignore" });
  for (let i = 0; i < 40; i++) {
    try {
      const r = await fetch(`http://127.0.0.1:${edgePort}/_ferrum/health`);
      if (r.ok) break;
    } catch {
      // wait
    }
    await new Promise((r) => setTimeout(r, 150));
  }

  const token = signHs256({ sub: "u1", tenantId: "t1", exp: Math.floor(Date.now() / 1000) + 600 }, jwtSecret);
  // Warm up cache once
  await fetch(`http://127.0.0.1:${edgePort}/baseline/orders/ord-1`, {
    headers: { Authorization: `Bearer ${token}` },
  });

  const concurrency = 24;
  const totalRequests = 2000;
  const baseline = await runLoad(`http://127.0.0.1:${upstreamPort}/baseline/orders/ord-1`, token, concurrency, totalRequests);
  const direct = await runLoad(`http://127.0.0.1:${edgePort}/direct/orders/ord-1`, token, concurrency, totalRequests);
  const cached = await runLoad(`http://127.0.0.1:${edgePort}/baseline/orders/ord-1`, token, concurrency, totalRequests);

  console.table({
    "Node Upstream (2 SQL queries)": baseline,
    "FerrumEdge Phase 2 (Compiled Direct, 1 SQL)": direct,
    "FerrumEdge Phase 1 (Edge Moka Cache Hit)": cached,
  });

  proc.kill("SIGTERM");
  upstream.close();
  await pool.end();
  execFileSync("docker", ["rm", "-f", containerName], { stdio: "ignore" });
  rmSync(tmpDir, { recursive: true, force: true });
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
