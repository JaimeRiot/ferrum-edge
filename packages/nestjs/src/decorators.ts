import { SetMetadata } from "@nestjs/common";

export const FERRUM_CACHE_META = "ferrum:edge_cache";
export const FERRUM_INVALIDATE_META = "ferrum:edge_invalidate";
export const FERRUM_BYPASS_META = "ferrum:edge_bypass";
export const FERRUM_DIRECT_META = "ferrum:edge_direct";

export interface EdgeCacheDecoratorOptions {
  ttlMs: number;
  swrMs?: number;
  varyHeaders?: string[];
  varyClaims?: string[];
  dependsOnTables?: string[];
  scopeByUser?: boolean;
  tenantClaim?: string;
}

export interface EdgeDirectDecoratorOptions {
  shadow?: boolean;
  canaryPercent?: number;
  tenantColumn?: string;
}

/**
 * Marks a NestJS route as edge-cacheable by the FerrumEdge Rust daemon.
 */
export const EdgeCache = (options: EdgeCacheDecoratorOptions) =>
  SetMetadata(FERRUM_CACHE_META, options);

/**
 * Marks a mutation route to immediately invalidate cached entries for these PostgreSQL tables.
 */
export const EdgeInvalidate = (tables: string[]) =>
  SetMetadata(FERRUM_INVALIDATE_META, tables);

/**
 * Forces a route to always pass through untouched to NestJS.
 */
export const EdgeBypass = () => SetMetadata(FERRUM_BYPASS_META, true);

/**
 * Opts an eligible NestJS + Drizzle read endpoint into direct Rust SQL execution.
 */
export const EdgeDirect = (options: EdgeDirectDecoratorOptions = {}) =>
  SetMetadata(FERRUM_DIRECT_META, options);
