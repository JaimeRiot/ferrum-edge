import { spawn } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { analyzeNestDrizzleProject } from "@ferrum-edge/adapter-drizzle";
import {
  buildSignedManifest,
  detectPlatformTarget,
  EdgeConfigJson,
  resolveFerrumBinary,
} from "@ferrum-edge/core";

export async function runCli(args: string[]): Promise<number> {
  const [cmd = "help", ...rest] = args;
  switch (cmd) {
    case "init":
      return cmdInit(rest);
    case "doctor":
      return cmdDoctor();
    case "inspect":
      return cmdInspect(rest);
    case "compile":
      return cmdCompile(rest);
    case "start":
      return cmdStart(rest);
    case "help":
    case "--help":
    case "-h":
      printHelp();
      return 0;
    default:
      console.error(`Unknown command: ${cmd}`);
      printHelp();
      return 1;
  }
}

function cmdInit(args: string[]): number {
  const outPath = resolve(getFlag(args, "--out") ?? "ferrum.config.json");
  if (existsSync(outPath)) {
    console.error(`Config already exists at ${outPath}`);
    return 1;
  }
  const template: EdgeConfigJson = {
    listen_addr: "0.0.0.0:3000",
    upstream_url: "http://127.0.0.1:3001",
    manifest_path: "./dist/ferrum.manifest.json",
    cache_max_bytes: 268435456,
    ryow_window_ms: 1500,
    shutdown_drain_secs: 10,
    postgres: {
      dsn: "postgres://postgres:postgres@127.0.0.1:5432/app",
      max_connections: 32,
    },
    cdc: {
      enabled: true,
      dsn: "postgres://postgres:postgres@127.0.0.1:5432/app",
      publication_name: "ferrum_pub",
      slot_name: "ferrum_slot",
    },
    rate_limit: {
      enabled: true,
      requests_per_second: 200,
      burst_size: 400,
    },
  };
  writeFileSync(outPath, `${JSON.stringify(template, null, 2)}\n`);
  console.log(`Created ${outPath}`);
  return 0;
}

function cmdDoctor(): number {
  console.log(`Node.js: ${process.version}`);
  console.log(`Platform target: ${detectPlatformTarget()}`);
  try {
    const bin = resolveFerrumBinary();
    console.log(`Native binary: OK (${bin})`);
    return 0;
  } catch (err) {
    console.error(
      `Native binary: MISSING (${err instanceof Error ? err.message : String(err)})`,
    );
    return 1;
  }
}

function cmdInspect(args: string[]): number {
  const tsconfigPath = resolve(getFlag(args, "--tsconfig") ?? "tsconfig.json");
  const globalPrefix = getFlag(args, "--prefix") ?? "";
  const asJson = args.includes("--json");

  const report = analyzeNestDrizzleProject({ tsconfigPath, globalPrefix });
  if (asJson) {
    console.log(JSON.stringify(report, null, 2));
    return 0;
  }

  console.log(
    `Routes analyzed: ${report.summary.total} | COMPILED_DIRECT: ${report.summary.compiledDirect} | EDGE_CACHED_PROXY: ${report.summary.edgeCachedProxy} | PASS_THROUGH: ${report.summary.passThrough}`,
  );
  for (const r of report.routes) {
    console.log(
      `- [${r.mode}] ${r.method} ${r.path_pattern} (${r.id})${r.reason ? ` -> ${r.reason}` : ""}`,
    );
  }
  return 0;
}

function cmdCompile(args: string[]): number {
  const tsconfigPath = resolve(getFlag(args, "--tsconfig") ?? "tsconfig.json");
  const outPath = resolve(getFlag(args, "--out") ?? "dist/ferrum.manifest.json");
  const globalPrefix = getFlag(args, "--prefix") ?? "";

  const report = analyzeNestDrizzleProject({ tsconfigPath, globalPrefix });
  const manifest = buildSignedManifest(report.routes);

  mkdirSync(dirname(outPath), { recursive: true });
  writeFileSync(outPath, `${JSON.stringify(manifest, null, 2)}\n`);
  console.log(
    `Compiled manifest (${manifest.routes.length} routes, sha256=${manifest.integrity_sha256.slice(0, 12)}...) -> ${outPath}`,
  );
  return 0;
}

async function cmdStart(args: string[]): Promise<number> {
  const bin = resolveFerrumBinary();
  const configPath = getFlag(args, "--config") ?? "ferrum.config.json";
  const manifestPath = getFlag(args, "--manifest");

  const binArgs = ["start"];
  if (existsSync(resolve(configPath))) {
    const raw = readFileSync(resolve(configPath), "utf8");
    JSON.parse(raw);
    binArgs.push("--config", resolve(configPath));
  }
  if (manifestPath) {
    binArgs.push("--manifest", resolve(manifestPath));
  }

  return new Promise((resolveExit) => {
    const child = spawn(bin, binArgs, { stdio: "inherit" });
    const forward = (sig: NodeJS.Signals) => {
      child.kill(sig);
    };
    process.on("SIGINT", () => forward("SIGINT"));
    process.on("SIGTERM", () => forward("SIGTERM"));
    child.on("exit", (code) => resolveExit(code ?? 0));
  });
}

function getFlag(args: string[], flag: string): string | undefined {
  const idx = args.indexOf(flag);
  if (idx >= 0 && idx + 1 < args.length) {
    return args[idx + 1];
  }
  return undefined;
}

function printHelp() {
  console.log(`ferrum-edge CLI

Usage:
  ferrum-edge init [--out ferrum.config.json]
  ferrum-edge doctor
  ferrum-edge inspect [--tsconfig tsconfig.json] [--prefix /api] [--json]
  ferrum-edge compile [--tsconfig tsconfig.json] [--out dist/ferrum.manifest.json]
  ferrum-edge start [--config ferrum.config.json] [--manifest dist/ferrum.manifest.json]`);
}
