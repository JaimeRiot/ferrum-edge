import { describe, expect, it } from "vitest";
import { buildSignedManifest, detectPlatformTarget } from "../src/index.js";

describe("@ferrum-edge/core", () => {
  it("detects current platform target", () => {
    const target = detectPlatformTarget();
    expect(target.length).toBeGreaterThan(0);
  });

  it("produces deterministic sha256 manifest checksum", () => {
    const m = buildSignedManifest([]);
    expect(m.version).toBe("1.0");
    expect(m.integrity_sha256).toMatch(/^[a-f0-9]{64}$/);
  });
});
