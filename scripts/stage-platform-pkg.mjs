import { chmodSync, copyFileSync, mkdirSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";

const PLATFORMS = [
  { id: "linux-x64-gnu", os: "linux", cpu: "x64", libc: "glibc", bin: "ferrum-edge" },
  { id: "linux-x64-musl", os: "linux", cpu: "x64", libc: "musl", bin: "ferrum-edge" },
  { id: "linux-arm64-gnu", os: "linux", cpu: "arm64", libc: "glibc", bin: "ferrum-edge" },
  { id: "linux-arm64-musl", os: "linux", cpu: "arm64", libc: "musl", bin: "ferrum-edge" },
  { id: "darwin-arm64", os: "darwin", cpu: "arm64", bin: "ferrum-edge" },
  { id: "darwin-x64", os: "darwin", cpu: "x64", bin: "ferrum-edge" },
  { id: "win32-x64-msvc", os: "win32", cpu: "x64", bin: "ferrum-edge.exe" },
];

const version = "0.1.0";
const root = resolve(import.meta.dirname, "..");

for (const p of PLATFORMS) {
  const pkgDir = join(root, "packages", "platforms", p.id);
  mkdirSync(join(pkgDir, "bin"), { recursive: true });
  const pkgJson = {
    name: `@ferrum-edge/bin-${p.id}`,
    version,
    description: `Prebuilt FerrumEdge Rust binary for ${p.id}`,
    license: "MIT OR Apache-2.0",
    os: [p.os],
    cpu: [p.cpu],
    ...(p.libc ? { libc: [p.libc] } : {}),
    files: ["bin"],
  };
  writeFileSync(join(pkgDir, "package.json"), `${JSON.stringify(pkgJson, null, 2)}\n`);
}

// Optional CLI invocation: node scripts/stage-platform-pkg.mjs <platform-id> <binary-path>
const [, , targetId, binaryPath] = process.argv;
if (targetId && binaryPath) {
  const match = PLATFORMS.find((p) => p.id === targetId);
  if (!match) {
    throw new Error(`Unknown platform id: ${targetId}`);
  }
  const dest = join(root, "packages", "platforms", match.id, "bin", match.bin);
  copyFileSync(resolve(binaryPath), dest);
  if (match.os !== "win32") {
    chmodSync(dest, 0o755);
  }
  console.log(`Staged ${dest}`);
}
