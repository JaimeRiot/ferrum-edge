import { describe, expect, it } from "vitest";
import {
  EdgeBypass,
  EdgeCache,
  EdgeDirect,
  EdgeInvalidate,
  FERRUM_BYPASS_META,
  FERRUM_CACHE_META,
  FERRUM_DIRECT_META,
  FERRUM_INVALIDATE_META,
  FerrumEdgeModule,
} from "../src/index.js";

describe("@ferrum-edge/nestjs", () => {
  it("attaches expected decorator metadata", () => {
    class OrdersController {
      @EdgeCache({ ttlMs: 5000, dependsOnTables: ["orders"] })
      @EdgeDirect({ shadow: true, canaryPercent: 0, tenantColumn: "tenant_id" })
      list() {}

      @EdgeInvalidate(["orders"])
      update() {}

      @EdgeBypass()
      stream() {}
    }

    const cacheMeta = Reflect.getMetadata(
      FERRUM_CACHE_META,
      OrdersController.prototype.list,
    );
    expect(cacheMeta.ttlMs).toBe(5000);

    const directMeta = Reflect.getMetadata(
      FERRUM_DIRECT_META,
      OrdersController.prototype.list,
    );
    expect(directMeta.shadow).toBe(true);

    const invMeta = Reflect.getMetadata(
      FERRUM_INVALIDATE_META,
      OrdersController.prototype.update,
    );
    expect(invMeta).toEqual(["orders"]);

    const bypassMeta = Reflect.getMetadata(
      FERRUM_BYPASS_META,
      OrdersController.prototype.stream,
    );
    expect(bypassMeta).toBe(true);
  });

  it("creates dynamic module cleanly", () => {
    const mod = FerrumEdgeModule.forRoot({ serviceName: "orders-api" });
    expect(mod.global).toBe(true);
    expect(mod.controllers?.length).toBe(1);
  });
});
