import { createHash } from "node:crypto";
import { FerrumManifest, MANIFEST_VERSION, RouteSpec } from "./types.js";

function isOmittable(v: unknown): boolean {
  if (v === null || v === undefined || v === false) return true;
  if (Array.isArray(v) && v.length === 0) return true;
  if (typeof v === "object" && Object.keys(v as Record<string, unknown>).length === 0) return true;
  return false;
}

function canonicalizeJson(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(canonicalizeJson);
  }
  if (value !== null && typeof value === "object") {
    const record = value as Record<string, unknown>;
    const sorted: Record<string, unknown> = {};
    for (const key of Object.keys(record).sort()) {
      const v = canonicalizeJson(record[key]);
      if (!isOmittable(v)) {
        sorted[key] = v;
      }
    }
    return sorted;
  }
  return value;
}

/**
 * Computes the exact SHA-256 checksum verified by Rust's `FerrumManifest::verify_integrity`.
 */
export function buildSignedManifest(routes: RouteSpec[]): FerrumManifest {
  const canonical = canonicalizeJson({
    version: MANIFEST_VERSION,
    routes,
  });
  const payload = JSON.stringify(canonical);
  const hash = createHash("sha256").update(payload).digest("hex");
  return {
    version: MANIFEST_VERSION,
    integrity_sha256: hash,
    routes,
  };
}
