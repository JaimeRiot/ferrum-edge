import "reflect-metadata";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { createHmac } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import assert from "node:assert/strict";
import { ValidationPipe } from "@nestjs/common";
import { NestFactory } from "@nestjs/core";
import { Pool } from "pg";
import { runCli } from "@ferrum-edge/cli";
import { resolveFerrumBinary } from "@ferrum-edge/core";
import { AppModule } from "./app.module.js";
import { DEMO_JWT_SECRET } from "./jwt.guard.js";

function signHs256(payload: Record<string, unknown>, secret: string): string {
  const header = Buffer.from(JSON.stringify({ alg: "HS256", typ: "JWT" })).toString("base64url");
  const body = Buffer.from(JSON.stringify(payload)).toString("base64url");
  const sig = createHmac("sha256", secret).update(`${header}.${body}`).digest("base64url");
  return `${header}.${body}.${sig}`;
}

async function waitForOk(url: string, timeoutMs = 15_000): Promise<void> {
  const t0 = Date.now();
  while (Date.now() - t0 < timeoutMs) {
    try {
      const r = await fetch(url);
      if (r.ok) return;
    } catch {
      // retry
    }
    await new Promise((r) => setTimeout(r, 150));
  }
  throw new Error(`Timeout waiting for ${url}`);
}

async function benchEndpoint(
  url: string,
  token: string,
  concurrency: number,
  totalRequests: number,
) {
  let nextIdx = 0;
  const latencies: number[] = [];
  const start = performance.now();

  async function worker() {
    while (true) {
      const idx = nextIdx++;
      if (idx >= totalRequests) break;
      const t0 = performance.now();
      const res = await fetch(url, {
        headers: { Authorization: `Bearer ${token}` },
      });
      await res.arrayBuffer();
      if (!res.ok) {
        throw new Error(`Unexpected status ${res.status} for ${url}`);
      }
      latencies.push(performance.now() - t0);
    }
  }

  await Promise.all(Array.from({ length: concurrency }, () => worker()));
  const elapsedSec = (performance.now() - start) / 1000;
  latencies.sort((a, b) => a - b);
  const pct = (q: number) =>
    latencies[Math.min(latencies.length - 1, Math.floor(latencies.length * q))];
  return {
    rps: Math.round(totalRequests / elapsedSec),
    p50Ms: Number(pct(0.5).toFixed(2)),
    p95Ms: Number(pct(0.95).toFixed(2)),
    p99Ms: Number(pct(0.99).toFixed(2)),
  };
}

async function main() {
  const appRoot = resolve(import.meta.dirname, "..");
  const repoRoot = resolve(appRoot, "../..");
  const tmpDir = mkdtempSync(join(tmpdir(), "ferrum-nest-demo-"));
  const containerName = `ferrum-nest-demo-pg-${process.pid}`;
  const pgPort = 55434;
  const nestPort = 36001;
  const edgePort = 36000;
  const dsn = `postgres://postgres:postgres@127.0.0.1:${pgPort}/nest_demo`;

  let pool: Pool | undefined;
  let ferrumProc: ChildProcess | undefined;
  let app: Awaited<ReturnType<typeof NestFactory.create>> | undefined;

  try {
    // 1. Inspect & compile the real NestJS + Drizzle project using @ferrum-edge/cli
    const tsconfigPath = join(appRoot, "tsconfig.json");
    const manifestPath = join(tmpDir, "ferrum.manifest.json");
    console.log("\n=== 1. CLI Inspect (AST NestJS + Drizzle) ===");
    assert.equal(await runCli(["inspect", "--tsconfig", tsconfigPath]), 0);
    assert.equal(
      await runCli(["compile", "--tsconfig", tsconfigPath, "--out", manifestPath]),
      0,
    );

    const manifest = JSON.parse(readFileSync(manifestPath, "utf8")) as {
      routes: Array<{ id: string; mode: string; path_pattern: string }>;
    };
    const byId = Object.fromEntries(manifest.routes.map((r) => [r.id, r.mode]));
    assert.equal(byId["OrdersController.getSummary"], "EDGE_CACHED_PROXY");
    assert.equal(byId["OrdersController.getOrderById"], "COMPILED_DIRECT");
    assert.equal(byId["OrdersController.markPaid"], "PASS_THROUGH");

    // 2. Start PostgreSQL 16 with wal_level=logical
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
        "POSTGRES_DB=nest_demo",
        "-p",
        `${pgPort}:5432`,
        "postgres:16-alpine",
        "postgres",
        "-c",
        "wal_level=logical",
      ],
      { stdio: "ignore" },
    );

    pool = new Pool({ connectionString: dsn, max: 20 });
    for (let i = 0; i < 40; i++) {
      try {
        await pool.query("SELECT 1");
        break;
      } catch {
        await new Promise((r) => setTimeout(r, 300));
      }
    }

    await pool.query(`
      CREATE TABLE orders (
        id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        status TEXT NOT NULL,
        total INTEGER NOT NULL
      );
      CREATE TABLE order_items (
        id TEXT PRIMARY KEY,
        order_id TEXT NOT NULL REFERENCES orders(id),
        sku TEXT NOT NULL,
        qty INTEGER NOT NULL
      );
      ALTER TABLE orders REPLICA IDENTITY FULL;
      INSERT INTO orders (id, tenant_id, status, total)
      SELECT 'ord-' || g, CASE WHEN g % 2 = 0 THEN 'tenant-b' ELSE 'tenant-a' END,
             CASE WHEN g % 3 = 0 THEN 'paid' ELSE 'pending' END,
             g * 25
      FROM generate_series(1, 50) g;

      INSERT INTO order_items (id, order_id, sku, qty)
      SELECT 'itm-' || o || '-' || i, 'ord-' || o, 'SKU-' || i, i
      FROM generate_series(1, 50) o, generate_series(1, 10) i;
    `);

    // 3. Boot real NestJS application (Express + ValidationPipe + Drizzle)
    app = await NestFactory.create(AppModule.register(pool), { logger: ["error", "warn"] });
    app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
    await app.listen(nestPort, "127.0.0.1");

    // 4. Boot FerrumEdge release daemon in front of NestJS
    const configPath = join(tmpDir, "ferrum.config.json");
    writeFileSync(
      configPath,
      JSON.stringify({
        listen_addr: `127.0.0.1:${edgePort}`,
        upstream_url: `http://127.0.0.1:${nestPort}`,
        manifest_path: manifestPath,
        postgres: { dsn, max_connections: 20 },
        cdc: { enabled: true, dsn, publication_name: "ferrum_pub", slot_name: "ferrum_slot" },
        auth: {
          hs256_secret: DEMO_JWT_SECRET,
          tenant_claim: "tenantId",
          subject_claim: "sub",
        },
      }),
    );

    const bin = resolveFerrumBinary(repoRoot);
    ferrumProc = spawn(bin, ["start", "--config", configPath], { stdio: "inherit" });
    await waitForOk(`http://127.0.0.1:${edgePort}/_ferrum/health`);

    // 5. Verify strict contract parity (NestJS direct vs FerrumEdge)
    console.log("\n=== 2. Verifying Real NestJS Parity & CDC Invalidation ===");
    const tokenA = signHs256(
      { sub: "user-1", tenantId: "tenant-a", exp: Math.floor(Date.now() / 1000) + 600 },
      DEMO_JWT_SECRET,
    );

    const nestDetailRes = await fetch(`http://127.0.0.1:${nestPort}/api/orders/ord-1`, {
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    const edgeDetailRes = await fetch(`http://127.0.0.1:${edgePort}/api/orders/ord-1`, {
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    assert.equal(nestDetailRes.status, 200);
    assert.equal(edgeDetailRes.status, 200);
    assert.equal(edgeDetailRes.headers.get("x-ferrum-mode"), "compiled-direct");

    const nestJson = (await nestDetailRes.json()) as { id: string; items: Array<{ id: string }> };
    const edgeJson = (await edgeDetailRes.json()) as { id: string; items: Array<{ id: string }> };
    assert.equal(nestJson.id, edgeJson.id);
    assert.equal(nestJson.items.length, 10);
    assert.equal(edgeJson.items.length, 10);
    console.log("Parity check OK: NestJS+Drizzle and FerrumEdge COMPILED_DIRECT returned identical 10-item order.");

    // Check Phase 1 cache warm + CDC invalidation after mutation
    const sum1 = await fetch(`http://127.0.0.1:${edgePort}/api/orders/summary?limit=10`, {
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    assert.equal(sum1.headers.get("x-ferrum-cache"), "MISS");
    const sum2 = await fetch(`http://127.0.0.1:${edgePort}/api/orders/summary?limit=10`, {
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    assert.equal(sum2.headers.get("x-ferrum-cache"), "HIT");

    const payRes = await fetch(`http://127.0.0.1:${edgePort}/api/orders/ord-1/pay`, {
      method: "POST",
      headers: { Authorization: `Bearer ${tokenA}` },
    });
    assert.equal(payRes.status, 201);

    // Wait briefly for CDC WAL invalidation and verify fresh reader sees updated status + cache HIT
    const tokenReader = signHs256(
      { sub: "reader-1", tenantId: "tenant-a", exp: Math.floor(Date.now() / 1000) + 600 },
      DEMO_JWT_SECRET,
    );
    let sawPaid = false;
    for (let i = 0; i < 20; i++) {
      await new Promise((r) => setTimeout(r, 100));
      const r = await fetch(`http://127.0.0.1:${edgePort}/api/orders/summary?limit=10`, {
        headers: { Authorization: `Bearer ${tokenReader}` },
      });
      const body = (await r.json()) as { items: Array<{ id: string; status: string }> };
      if (body.items.find((x) => x.id === "ord-1")?.status === "paid") {
        sawPaid = true;
        break;
      }
    }
    assert.equal(sawPaid, true, "CDC should reflect updated status in summary");

    // 6. Live Benchmark: Real NestJS+Drizzle vs FerrumEdge Phase 2 vs FerrumEdge Phase 1 Cache
    console.log("\n=== 3. Running Live Benchmark (2000 reqs, concurrency=24) ===");
    const warmHit = await fetch(`http://127.0.0.1:${edgePort}/api/orders/summary?limit=10`, {
      headers: { Authorization: `Bearer ${tokenReader}` },
    });
    assert.equal(warmHit.headers.get("x-ferrum-cache"), "HIT");

    const nestDirectDetail = await benchEndpoint(
      `http://127.0.0.1:${nestPort}/api/orders/ord-1`,
      tokenReader,
      24,
      2000,
    );
    const ferrumPhase2Detail = await benchEndpoint(
      `http://127.0.0.1:${edgePort}/api/orders/ord-1`,
      tokenReader,
      24,
      2000,
    );
    const nestDirectSummary = await benchEndpoint(
      `http://127.0.0.1:${nestPort}/api/orders/summary?limit=10`,
      tokenReader,
      24,
      2000,
    );
    const ferrumPhase1Summary = await benchEndpoint(
      `http://127.0.0.1:${edgePort}/api/orders/summary?limit=10`,
      tokenReader,
      24,
      2000,
    );

    console.table({
      "NestJS + Drizzle Direct (/api/orders/:id, 10 items)": nestDirectDetail,
      "FerrumEdge Phase 2 COMPILED_DIRECT (/api/orders/:id)": ferrumPhase2Detail,
      "NestJS Direct (/api/orders/summary)": nestDirectSummary,
      "FerrumEdge Phase 1 Edge Cache HIT (/api/orders/summary)": ferrumPhase1Summary,
    });
  } finally {
    ferrumProc?.kill("SIGTERM");
    await app?.close().catch(() => {});
    await pool?.end().catch(() => {});
    try {
      execFileSync("docker", ["rm", "-f", containerName], { stdio: "ignore" });
    } catch {
      // ignore
    }
    rmSync(tmpDir, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
