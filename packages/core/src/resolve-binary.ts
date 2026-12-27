import { existsSync, readdirSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";

const require = createRequire(import.meta.url);

export type PlatformTarget =
  | "linux-x64-gnu"
  | "linux-x64-musl"
  | "linux-arm64-gnu"
  | "linux-arm64-musl"
  | "darwin-arm64"
  | "darwin-x64"
  | "win32-x64-msvc";

export function detectPlatformTarget(): PlatformTarget {
  const { platform, arch } = process;

  if (platform === "darwin" && arch === "arm64") return "darwin-arm64";
  if (platform === "darwin" && arch === "x64") return "darwin-x64";
  if (platform === "win32" && arch === "x64") return "win32-x64-msvc";

  if (platform === "linux") {
    const isMusl = detectLinuxMusl();
    if (arch === "x64") {
      return isMusl ? "linux-x64-musl" : "linux-x64-gnu";
    }
    if (arch === "arm64") {
      return isMusl ? "linux-arm64-musl" : "linux-arm64-gnu";
    }
  }

  throw new Error(
    `Unsupported platform/architecture for @ferrum-edge/core: ${platform}/${arch}`,
  );
}

function detectLinuxMusl(): boolean {
  try {
    const report = process.report?.getReport?.() as
      | { header?: { glibcVersionRuntime?: string } }
      | undefined;
    if (report?.header?.glibcVersionRuntime) {
      return false;
    }
  } catch {
    // ignore and inspect /lib
  }
  try {
    const libs = readdirSync("/lib");
    if (libs.some((f) => f.startsWith("ld-musl-"))) {
      return true;
    }
  } catch {
    // ignore
  }
  return false;
}

export function resolveFerrumBinary(cwd = process.cwd()): string {
  const envPath = process.env.FERRUM_BIN_PATH;
  if (envPath && existsSync(envPath)) {
    return envPath;
  }

  const target = detectPlatformTarget();
  const exeName = process.platform === "win32" ? "ferrum-edge.exe" : "ferrum-edge";
  const pkgName = `@ferrum-edge/bin-${target}`;

  try {
    const pkgJsonPath = require.resolve(`${pkgName}/package.json`);
    const candidate = join(dirname(pkgJsonPath), "bin", exeName);
    if (existsSync(candidate)) {
      return candidate;
    }
  } catch {
    // fall through to local workspace build paths
  }

  const localCandidates = [
    resolve(cwd, "target/release", exeName),
    resolve(cwd, "target/debug", exeName),
    resolve(cwd, "../../target/release", exeName),
    resolve(cwd, "../../target/debug", exeName),
  ];
  for (const candidate of localCandidates) {
    if (existsSync(candidate)) {
      return candidate;
    }
  }

  throw new Error(
    `Could not locate FerrumEdge native binary (${pkgName}). Install ${pkgName} or set FERRUM_BIN_PATH.`,
  );
}
