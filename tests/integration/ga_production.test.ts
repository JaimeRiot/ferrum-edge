import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { createHmac, createSign, generateKeyPairSync, type KeyObject } from "node:crypto";
import { createServer, type Server } from "node:http";
import { chmodSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Pool } from "pg";
import { buildSignedManifest, resolveFerrumBinary, type RouteSpec } from "@ferrum-edge/core";

function signRs256(
  payload: Record<string, unknown>,
  privateKey: KeyObject,
  kid: string,
): string {
  const header = Buffer.from(JSON.stringify({ alg: "RS256", typ: "JWT", kid })).toString("base64url");
  const body = Buffer.from(JSON.stringify(payload)).toString("base64url");
  const signingInput = `${header}.${body}`;
  const sig = createSign("RSA-SHA256").update(signingInput).sign(privateKey).toString("base64url");
  return `${signingInput}.${sig}`;
}

async function waitForHealth(
  url: string,
  predicate: (body: Record<string, unknown>) => boolean,
  timeoutMs = 25_000,
): Promise<Record<string, unknown>> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    try {
      const res = await fetch(url);
      const json = (await res.json()) as Record<string, unknown>;
      if (res.ok && predicate(json)) return json;
    } catch {
      // retry
    }
    await new Promise((r) => setTimeout(r, 150));
  }
  throw new Error(`Timed out waiting for health condition on ${url}`);
}

describe("Multi-Replica GA Verification: PostgreSQL TLS, JWKS RS256 Rotation & Redis Cluster", () => {
  describe("PostgreSQL 16 TLS (verify-full) + Live JWKS RS256 Rotation", () => {
    const containerName = `ferrum-tls-pg-${process.pid}`;
    const pgPort = 55438;
    const edgePort = 38020;
    const upstreamPort = 38021;
    const jwksPort = 38022;
    const dsn = `postgres://postgres:postgres@localhost:${pgPort}/ferrum_tls`;

    let tmpDir: string;
    let sslDir: string;
    let pgPool: Pool;
    let upstreamServer: Server;
    let jwksServer: Server;
    let ferrumProc: ChildProcess;
    let upstreamHits = 0;

    const k1 = generateKeyPairSync("rsa", { modulusLength: 2048 });
    const k2 = generateKeyPairSync("rsa", { modulusLength: 2048 });
    let activeJwksKeys: Array<Record<string, unknown>> = [];

    beforeAll(async () => {
      tmpDir = mkdtempSync(join(tmpdir(), "ferrum-ga-tls-"));
      sslDir = join(tmpDir, "ssl");
      mkdirSync(sslDir, { recursive: true });

      // Generate CA + server certificate with IP/DNS SANs for verify-full
      execFileSync("openssl", [
        "req",
        "-new",
        "-x509",
        "-nodes",
        "-days",
        "7",
        "-subj",
        "/CN=FerrumTestCA",
        "-keyout",
        join(sslDir, "ca.key"),
        "-out",
        join(sslDir, "ca.crt"),
      ]);
      writeFileSync(
        join(sslDir, "ext.cnf"),
        "subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n",
      );
      execFileSync("openssl", [
        "req",
        "-new",
        "-nodes",
        "-subj",
        "/CN=localhost",
        "-keyout",
        join(sslDir, "server.key"),
        "-out",
        join(sslDir, "server.csr"),
      ]);
      execFileSync("openssl", [
        "x509",
        "-req",
        "-days",
        "7",
        "-in",
        join(sslDir, "server.csr"),
        "-CA",
        join(sslDir, "ca.crt"),
        "-CAkey",
        join(sslDir, "ca.key"),
        "-CAcreateserial",
        "-extfile",
        join(sslDir, "ext.cnf"),
        "-out",
        join(sslDir, "server.crt"),
      ]);
      chmodSync(join(sslDir, "server.crt"), 0o644);
      chmodSync(join(sslDir, "ca.crt"), 0o644);

      const jwk1 = { ...(k1.publicKey.export({ format: "jwk" }) as object), kid: "k1", alg: "RS256", use: "sig" };
      activeJwksKeys = [jwk1];

      jwksServer = createServer((_req, res) => {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ keys: activeJwksKeys }));
      });
      await new Promise<void>((r) => jwksServer.listen(jwksPort, "127.0.0.1", r));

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
          "POSTGRES_DB=ferrum_tls",
          "-v",
          `${sslDir}:/ssl-src:ro`,
          "-p",
          `${pgPort}:5432`,
          "postgres:16-alpine",
          "sh",
          "-c",
          [
            "mkdir -p /tmp/pgssl",
            "cp /ssl-src/ca.crt /ssl-src/server.crt /ssl-src/server.key /tmp/pgssl/",
            "chown -R postgres:postgres /tmp/pgssl",
            "chmod 600 /tmp/pgssl/server.key",
            "exec docker-entrypoint.sh postgres -c wal_level=logical -c max_replication_slots=4 -c max_wal_senders=4 -c ssl=on -c ssl_cert_file=/tmp/pgssl/server.crt -c ssl_key_file=/tmp/pgssl/server.key -c ssl_ca_file=/tmp/pgssl/ca.crt",
          ].join(" && "),
        ],
        { stdio: "ignore" },
      );

      for (let i = 0; i < 45; i++) {
        try {
          pgPool = new Pool({ connectionString: dsn, ssl: { rejectUnauthorized: false } });
          await pgPool.query("SELECT 1");
          break;
        } catch {
          await new Promise((r) => setTimeout(r, 300));
        }
      }

      await pgPool.query(`
        CREATE TABLE orders (
          id TEXT PRIMARY KEY,
          tenant_id TEXT NOT NULL,
          status TEXT NOT NULL,
          total INTEGER NOT NULL
        );
        ALTER TABLE orders REPLICA IDENTITY FULL;
        INSERT INTO orders (id, tenant_id, status, total) VALUES
          ('ord-1', 'tenant-a', 'open', 100),
          ('ord-2', 'tenant-b', 'open', 200);
      `);

      upstreamServer = createServer(async (_req, res) => {
        upstreamHits++;
        const { rows } = await pgPool.query(
          "SELECT id, status, total FROM orders WHERE tenant_id = 'tenant-a' ORDER BY id",
        );
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ items: rows }));
      });
      await new Promise<void>((r) => upstreamServer.listen(upstreamPort, "127.0.0.1", r));

      const routes: RouteSpec[] = [
        {
          id: "OrdersController.direct",
          method: "GET",
          path_pattern: "/api/tls/orders/:id",
          mode: "COMPILED_DIRECT",
          auth: { required: true, required_roles: [] },
          validation_ir: {
            params: [
              {
                name: "id",
                field_type: "string",
                required: true,
                pattern: "^ord-[0-9]+$",
              },
            ],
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
          },
          cache_policy: {
            ttl_ms: 30_000,
            depends_on_tables: ["orders"],
            tenant_claim: "tenantId",
          },
        },
        {
          id: "OrdersController.summary",
          method: "GET",
          path_pattern: "/api/tls/summary",
          mode: "EDGE_CACHED_PROXY",
          auth: { required: true, required_roles: [] },
          cache_policy: {
            ttl_ms: 30_000,
            depends_on_tables: ["orders"],
            tenant_claim: "tenantId",
          },
        },
      ];

      const manifestPath = join(tmpDir, "ferrum.manifest.json");
      const configPath = join(tmpDir, "ferrum.config.json");
      writeFileSync(manifestPath, JSON.stringify(buildSignedManifest(routes)));
      writeFileSync(
        configPath,
        JSON.stringify({
          instance_id: "tls-node-1",
          listen_addr: `127.0.0.1:${edgePort}`,
          upstream_url: `http://127.0.0.1:${upstreamPort}`,
          manifest_path: manifestPath,
          postgres: {
            dsn,
            max_connections: 10,
            ssl_mode: "verify-full",
            ca_pem_path: join(sslDir, "ca.crt"),
          },
          cdc: {
            enabled: true,
            dsn,
            publication_name: "ferrum_tls_pub",
            slot_name: "ferrum_tls_slot",
            ssl_mode: "verify-full",
            ca_pem_path: join(sslDir, "ca.crt"),
          },
          auth: {
            jwks_url: `http://127.0.0.1:${jwksPort}/.well-known/jwks.json`,
            issuer: "ferrum-ga-test",
            tenant_claim: "tenantId",
            subject_claim: "sub",
          },
        }),
      );

      const bin = resolveFerrumBinary(resolve(import.meta.dirname, "../.."));
      ferrumProc = spawn(bin, ["start", "--config", configPath], { stdio: "inherit" });
      await waitForHealth(
        `http://127.0.0.1:${edgePort}/_ferrum/health`,
        (b) => b.status === "ok" && b.dbConnected === true && b.cdcConnected === true,
      );
    }, 60_000);

    afterAll(async () => {
      ferrumProc?.kill("SIGTERM");
      upstreamServer?.close();
      jwksServer?.close();
      await pgPool?.end().catch(() => {});
      try {
        execFileSync("docker", ["rm", "-f", containerName], { stdio: "ignore" });
      } catch {
        // ignore
      }
      if (tmpDir) rmSync(tmpDir, { recursive: true, force: true });
    });

    it("authenticates RS256 JWKS, validates precompiled regex, rotates kid live, and invalidates CDC over verify-full TLS", async () => {
      const exp = Math.floor(Date.now() / 1000) + 300;
      const tokenK1 = signRs256(
        { sub: "rsa-user", tenantId: "tenant-a", iss: "ferrum-ga-test", exp },
        k1.privateKey,
        "k1",
      );

      // Invalid signature rejected
      const badTok = signRs256(
        { sub: "attacker", tenantId: "tenant-a", iss: "ferrum-ga-test", exp },
        k2.privateKey,
        "k1",
      );
      const unauth = await fetch(`http://127.0.0.1:${edgePort}/api/tls/orders/ord-1`, {
        headers: { Authorization: `Bearer ${badTok}` },
      });
      expect(unauth.status).toBe(401);

      // Precompiled regex rejects malformed param before Postgres
      const invalidParam = await fetch(`http://127.0.0.1:${edgePort}/api/tls/orders/bad_id`, {
        headers: { Authorization: `Bearer ${tokenK1}` },
      });
      expect(invalidParam.status).toBe(400);

      // Valid RS256 + verify-full TLS query succeeds
      const ok1 = await fetch(`http://127.0.0.1:${edgePort}/api/tls/orders/ord-1`, {
        headers: { Authorization: `Bearer ${tokenK1}` },
      });
      expect(ok1.status).toBe(200);
      expect(ok1.headers.get("x-ferrum-mode")).toBe("compiled-direct");
      expect(await ok1.json()).toEqual({ id: "ord-1", status: "open", total: 100 });

      // Cross-tenant isolation still enforced
      const crossTenant = await fetch(`http://127.0.0.1:${edgePort}/api/tls/orders/ord-2`, {
        headers: { Authorization: `Bearer ${tokenK1}` },
      });
      expect(crossTenant.status).toBe(404);

      // Warm cached proxy route
      const sum1 = await fetch(`http://127.0.0.1:${edgePort}/api/tls/summary`, {
        headers: { Authorization: `Bearer ${tokenK1}` },
      });
      expect(sum1.headers.get("x-ferrum-cache")).toBe("MISS");
      expect(upstreamHits).toBe(1);

      // Mutate directly in Postgres; CDC over TLS verify-full must invalidate cache
      await pgPool.query("UPDATE orders SET status = 'shipped-tls' WHERE id = 'ord-1'");

      let afterBody: { status: string } = { status: "" };
      const deadline = Date.now() + 4000;
      while (Date.now() < deadline) {
        const afterCdc = await fetch(`http://127.0.0.1:${edgePort}/api/tls/orders/ord-1`, {
          headers: { Authorization: `Bearer ${tokenK1}` },
        });
        const parsed = (await afterCdc.json()) as { status: string };
        if (parsed.status === "shipped-tls") {
          afterBody.status = parsed.status;
          break;
        }
        await new Promise((r) => setTimeout(r, 100));
      }
      expect(afterBody.status).toBe("shipped-tls");

      // Rotate JWKS to key k2 and ensure on-demand refresh succeeds
      const jwk2 = { ...(k2.publicKey.export({ format: "jwk" }) as object), kid: "k2", alg: "RS256", use: "sig" };
      activeJwksKeys = [jwk2];

      const tokenK2 = signRs256(
        { sub: "rsa-user", tenantId: "tenant-a", iss: "ferrum-ga-test", exp },
        k2.privateKey,
        "k2",
      );
      const rotated = await fetch(`http://127.0.0.1:${edgePort}/api/tls/summary`, {
        headers: { Authorization: `Bearer ${tokenK2}` },
      });
      expect(rotated.status).toBe(200);
      expect(rotated.headers.get("x-ferrum-cache")).toBe("MISS");
      const rotatedJson = (await rotated.json()) as { items: Array<{ status: string }> };
      expect(rotatedJson.items[0].status).toBe("shipped-tls");
    });
  });

  describe("Multi-Replica Cluster (2 Replicas + Redis 7 + Per-Replica CDC Slots)", () => {
    const pgContainer = `ferrum-cluster-pg-${process.pid}`;
    const redisContainer = `ferrum-cluster-redis-${process.pid}`;
    const pgPort = 55439;
    const redisPort = 6399;
    const upstreamPort = 38001;
    const replica1Port = 38000;
    const replica2Port = 38010;
    const dsn = `postgres://postgres:postgres@127.0.0.1:${pgPort}/ferrum_cluster`;
    const jwtSecret = "cluster-shared-jwt-secret";
    const ryowSecret = "cluster-shared-ryow-secret";

    let tmpDir: string;
    let pgPool: Pool;
    let upstreamServer: Server;
    let replica1: ChildProcess;
    let replica2: ChildProcess;
    let summaryHits = 0;

    function signHs256(payload: Record<string, unknown>): string {
      const h = Buffer.from(JSON.stringify({ alg: "HS256", typ: "JWT" })).toString("base64url");
      const b = Buffer.from(JSON.stringify(payload)).toString("base64url");
      const sig = createHmac("sha256", jwtSecret).update(`${h}.${b}`).digest("base64url");
      return `${h}.${b}.${sig}`;
    }

    beforeAll(async () => {
      tmpDir = mkdtempSync(join(tmpdir(), "ferrum-ga-cluster-"));

      execFileSync(
        "docker",
        [
          "run",
          "-d",
          "--rm",
          "--name",
          pgContainer,
          "-e",
          "POSTGRES_PASSWORD=postgres",
          "-e",
          "POSTGRES_DB=ferrum_cluster",
          "-p",
          `${pgPort}:5432`,
          "postgres:16-alpine",
          "postgres",
          "-c",
          "wal_level=logical",
          "-c",
          "max_replication_slots=8",
          "-c",
          "max_wal_senders=8",
        ],
        { stdio: "ignore" },
      );

      execFileSync(
        "docker",
        ["run", "-d", "--rm", "--name", redisContainer, "-p", `${redisPort}:6379`, "redis:7-alpine"],
        { stdio: "ignore" },
      );

      for (let i = 0; i < 45; i++) {
        try {
          pgPool = new Pool({ connectionString: dsn });
          await pgPool.query("SELECT 1");
          break;
        } catch {
          await new Promise((r) => setTimeout(r, 300));
        }
      }

      await pgPool.query(`
        CREATE TABLE orders (
          id TEXT PRIMARY KEY,
          tenant_id TEXT NOT NULL,
          total INTEGER NOT NULL
        );
        ALTER TABLE orders REPLICA IDENTITY FULL;
        INSERT INTO orders (id, tenant_id, total) VALUES ('ord-1', 'tenant-a', 100);
      `);

      upstreamServer = createServer(async (req, res) => {
        if (req.url === "/api/orders/summary") {
          summaryHits++;
          const { rows } = await pgPool.query(
            "SELECT id, total FROM orders WHERE tenant_id = 'tenant-a' ORDER BY id",
          );
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ items: rows }));
          return;
        }
        if (req.method === "POST" && req.url === "/api/orders/ord-1/bump") {
          await pgPool.query("UPDATE orders SET total = total + 50 WHERE id = 'ord-1'");
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ bumped: true }));
          return;
        }
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ ok: true }));
      });
      await new Promise<void>((r) => upstreamServer.listen(upstreamPort, "127.0.0.1", r));

      const routes: RouteSpec[] = [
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
          id: "OrdersController.bump",
          method: "POST",
          path_pattern: "/api/orders/:id/bump",
          mode: "PASS_THROUGH",
          auth: { required: true, required_roles: [] },
          invalidate_tables: ["orders"],
        },
        {
          id: "ProbeController.rateLimit",
          method: "GET",
          path_pattern: "/api/rl-probe",
          mode: "PASS_THROUGH",
          auth: { required: true, required_roles: [], rate_limit_rps: 1, rate_limit_burst: 4 },
        },
      ];

      const manifestPath = join(tmpDir, "ferrum.manifest.json");
      writeFileSync(manifestPath, JSON.stringify(buildSignedManifest(routes)));

      const makeConfig = (instanceId: string, port: number) => {
        const p = join(tmpDir, `${instanceId}.json`);
        writeFileSync(
          p,
          JSON.stringify({
            instance_id: instanceId,
            listen_addr: `127.0.0.1:${port}`,
            upstream_url: `http://127.0.0.1:${upstreamPort}`,
            manifest_path: manifestPath,
            ryow_window_ms: 1500,
            ryow_secret: ryowSecret,
            postgres: { dsn, max_connections: 10 },
            cdc: {
              enabled: true,
              dsn,
              publication_name: "ferrum_ga_pub",
              slot_name: "ferrum_ga_slot",
              per_replica_slot: true,
              drop_slot_on_shutdown: true,
            },
            redis: {
              url: `redis://127.0.0.1:${redisPort}`,
              key_prefix: "ferrum_ga",
              l2_cache_enabled: true,
              distributed_rate_limit: true,
              op_timeout_ms: 200,
            },
            auth: { hs256_secret: jwtSecret, tenant_claim: "tenantId", subject_claim: "sub" },
          }),
        );
        return p;
      };

      const cfg1 = makeConfig("replica-one", replica1Port);
      const cfg2 = makeConfig("replica-two", replica2Port);
      const bin = resolveFerrumBinary(resolve(import.meta.dirname, "../.."));

      replica1 = spawn(bin, ["start", "--config", cfg1], { stdio: "inherit" });
      replica2 = spawn(bin, ["start", "--config", cfg2], { stdio: "inherit" });

      await Promise.all([
        waitForHealth(
          `http://127.0.0.1:${replica1Port}/_ferrum/health`,
          (b) => b.cdcConnected === true && b.redisConnected === true,
        ),
        waitForHealth(
          `http://127.0.0.1:${replica2Port}/_ferrum/health`,
          (b) => b.cdcConnected === true && b.redisConnected === true,
        ),
      ]);
    }, 60_000);

    afterAll(async () => {
      for (const proc of [replica1, replica2]) {
        if (proc && proc.exitCode === null) proc.kill("SIGTERM");
      }
      upstreamServer?.close();
      await pgPool?.end().catch(() => {});
      for (const c of [pgContainer, redisContainer]) {
        try {
          execFileSync("docker", ["rm", "-f", c], { stdio: "ignore" });
        } catch {
          // ignore
        }
      }
      if (tmpDir) rmSync(tmpDir, { recursive: true, force: true });
    });

    it("maintains per-replica CDC slots, L2 cache sharing, cross-replica RYOW/PubSub invalidation, distributed rate limits, Redis outage survival, and clean slot drop", async () => {
      const token = signHs256({
        sub: "cluster-user",
        tenantId: "tenant-a",
        exp: Math.floor(Date.now() / 1000) + 300,
      });

      // 1. Both replicas hold distinct active replication slots
      const slots = await pgPool.query(
        "SELECT slot_name, active FROM pg_replication_slots WHERE slot_name LIKE 'ferrum_ga_slot_%' ORDER BY slot_name",
      );
      expect(slots.rows).toEqual([
        { slot_name: "ferrum_ga_slot_replica_one", active: true },
        { slot_name: "ferrum_ga_slot_replica_two", active: true },
      ]);

      // 2. Warm replica-1 -> replica-2 serves HIT-L2 without hitting upstream
      const r1Warm = await fetch(`http://127.0.0.1:${replica1Port}/api/orders/summary`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      expect(r1Warm.headers.get("x-ferrum-cache")).toBe("MISS");
      expect(await r1Warm.json()).toEqual({ items: [{ id: "ord-1", total: 100 }] });
      expect(summaryHits).toBe(1);

      const r2L2Hit = await fetch(`http://127.0.0.1:${replica2Port}/api/orders/summary`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      expect(r2L2Hit.headers.get("x-ferrum-cache")).toBe("HIT-L2");
      expect(await r2L2Hit.json()).toEqual({ items: [{ id: "ord-1", total: 100 }] });
      expect(summaryHits).toBe(1);

      // 3. Mutate via replica-1 -> immediate read on replica-2 WITHOUT x-ferrum-ryow sees updated value
      const mut = await fetch(`http://127.0.0.1:${replica1Port}/api/orders/ord-1/bump`, {
        method: "POST",
        headers: { Authorization: `Bearer ${token}` },
      });
      expect(mut.status).toBe(200);
      expect(mut.headers.get("x-ferrum-ryow")).toBeTruthy();

      const r2AfterMut = await fetch(`http://127.0.0.1:${replica2Port}/api/orders/summary`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      expect(r2AfterMut.status).toBe(200);
      expect(await r2AfterMut.json()).toEqual({ items: [{ id: "ord-1", total: 150 }] });

      // 4. Distributed rate limit shared across replica-1 and replica-2 (burst = 4)
      const rl1 = await fetch(`http://127.0.0.1:${replica1Port}/api/rl-probe`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      const rl2 = await fetch(`http://127.0.0.1:${replica2Port}/api/rl-probe`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      const rl3 = await fetch(`http://127.0.0.1:${replica1Port}/api/rl-probe`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      const rl4 = await fetch(`http://127.0.0.1:${replica2Port}/api/rl-probe`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      expect([rl1.status, rl2.status, rl3.status, rl4.status]).toEqual([200, 200, 200, 200]);

      const rl5Blocked = await fetch(`http://127.0.0.1:${replica1Port}/api/rl-probe`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      expect(rl5Blocked.status).toBe(429);

      // 5. Kill Redis completely: both replicas must degrade safely without 5xx
      execFileSync("docker", ["rm", "-f", redisContainer], { stdio: "ignore" });
      await new Promise((r) => setTimeout(r, 250));

      const afterRedisDrop1 = await fetch(`http://127.0.0.1:${replica1Port}/api/orders/summary`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      const afterRedisDrop2 = await fetch(`http://127.0.0.1:${replica2Port}/api/orders/summary`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      expect(afterRedisDrop1.status).toBe(200);
      expect(afterRedisDrop2.status).toBe(200);

      // 6. Clean SIGTERM drops both per-replica CDC slots cleanly
      const exitP1 = new Promise<number | null>((r) => replica1.once("exit", r));
      const exitP2 = new Promise<number | null>((r) => replica2.once("exit", r));
      replica1.kill("SIGTERM");
      replica2.kill("SIGTERM");
      await Promise.all([exitP1, exitP2]);

      const remainingSlots = await pgPool.query(
        "SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE 'ferrum_ga_slot_%'",
      );
      expect(remainingSlots.rows).toEqual([]);
    });
  });
});
