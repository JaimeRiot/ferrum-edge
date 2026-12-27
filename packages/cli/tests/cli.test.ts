import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { runCli } from "../src/index.js";

describe("@ferrum-edge/cli", () => {
  it("initializes config and compiles signed manifest", async () => {
    const dir = mkdtempSync(join(tmpdir(), "ferrum-cli-"));
    const prev = process.cwd();
    try {
      process.chdir(dir);
      expect(await runCli(["init"])).toBe(0);

      writeFileSync(
        join(dir, "tsconfig.json"),
        JSON.stringify({ compilerOptions: { target: "ES2022" }, include: ["src"] }),
      );
      const outManifest = join(dir, "dist/ferrum.manifest.json");
      expect(await runCli(["compile", "--out", outManifest])).toBe(0);

      const manifest = JSON.parse(readFileSync(outManifest, "utf8"));
      expect(manifest.version).toBe("1.0");
      expect(manifest.integrity_sha256).toMatch(/^[a-f0-9]{64}$/);
    } finally {
      process.chdir(prev);
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
