import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { analyzeNestDrizzleProject } from "../src/index.js";

describe("@ferrum-edge/adapter-drizzle", () => {
  it("classifies NestJS + Drizzle endpoints across controllers and injected services", () => {
    const dir = mkdtempSync(join(tmpdir(), "ferrum-ast-"));
    try {
      const schemaFile = join(dir, "schema.ts");
      const serviceFile = join(dir, "orders.service.ts");
      const ctrlFile = join(dir, "orders.controller.ts");

      writeFileSync(
        schemaFile,
        `
        declare function pgTable(name: string, cols: any): any;
        declare function uuid(name: string): any;
        declare function text(name: string): any;
        declare function integer(name: string): any;
        declare function relations(table: any, cb: any): any;

        export const orders = pgTable("orders", {
          id: uuid("id"),
          status: text("status"),
          total: integer("total"),
          tenantId: text("tenant_id"),
        });

        export const orderItems = pgTable("order_items", {
          id: uuid("id"),
          orderId: uuid("order_id"),
          sku: text("sku"),
        });

        export const ordersRelations = relations(orders, ({ many }) => ({
          items: many(orderItems),
        }));

        export const orderItemsRelations = relations(orderItems, ({ one }) => ({
          order: one(orders, {
            fields: [orderItems.orderId],
            references: [orders.id],
          }),
        }));
        `,
      );

      writeFileSync(
        serviceFile,
        `
        declare const Injectable: any;
        declare const db: any;
        declare function and(...args: any[]): any;
        declare function eq(a: any, b: any): any;
        declare function gte(a: any, b: any): any;
        declare function desc(a: any): any;
        import { orders } from "./schema";

        @Injectable()
        export class OrdersService {
          findByMinTotal(status: string, minTotal: number) {
            return db
              .select()
              .from(orders)
              .where(and(eq(orders.status, status), gte(orders.total, minTotal)))
              .orderBy(desc(orders.total))
              .limit(25);
          }
        }
        `,
      );

      writeFileSync(
        ctrlFile,
        `
        declare const Controller: any;
        declare const Get: any;
        declare const Post: any;
        declare const Param: any;
        declare const Query: any;
        declare const ParseUUIDPipe: any;
        declare const EdgeCache: any;
        declare const EdgeInvalidate: any;
        declare const EdgeDirect: any;
        declare const db: any;
        declare function eq(a: any, b: any): any;
        import { orders } from "./schema";
        import { OrdersService } from "./orders.service";

        @Controller("api/orders")
        export class OrdersController {
          constructor(private readonly ordersService: OrdersService) {}

          @Get("search")
          @EdgeDirect({ tenantColumn: "tenant_id" })
          search(@Query("status") status: string, @Query("minTotal") minTotal: number) {
            return this.ordersService.findByMinTotal(status, minTotal);
          }

          @Get(":id")
          @EdgeDirect({ tenantColumn: "tenant_id" })
          @EdgeCache({ ttlMs: 5000, dependsOnTables: ["orders"] })
          getOne(@Param("id", ParseUUIDPipe) id: string) {
            return db.query.orders.findFirst({
              where: eq(orders.id, id),
              with: { items: true },
            });
          }

          @Post()
          @EdgeInvalidate(["orders"])
          createOrder() {
            return { created: true };
          }

          @Get("unsafe-side-effect")
          @EdgeDirect({ tenantColumn: "tenant_id" })
          unsafeGet() {
            db.insert(orders).values({ id: "x" });
            return db.query.orders.findMany({});
          }
        }
        `,
      );

      const report = analyzeNestDrizzleProject({
        fileNames: [schemaFile, serviceFile, ctrlFile],
      });

      expect(report.summary.total).toBe(4);
      expect(report.summary.compiledDirect).toBe(2);
      expect(report.summary.passThrough).toBe(2);

      const unsafeRoute = report.routes.find((r) => r.id === "OrdersController.unsafeGet");
      expect(unsafeRoute?.mode).toBe("PASS_THROUGH");

      const searchRoute = report.routes.find((r) => r.id === "OrdersController.search");
      expect(searchRoute?.query_ir?.filters?.map((f) => f.op)).toEqual(["eq", "gte"]);
      expect(searchRoute?.query_ir?.order_by?.[0]).toEqual({ column: "total", direction: "DESC" });

      const getRoute = report.routes.find((r) => r.id === "OrdersController.getOne");
      expect(getRoute?.validation_ir?.params?.[0]?.field_type).toBe("uuid");
      expect(getRoute?.query_ir?.relations?.[0]?.target_table).toBe("order_items");
      expect(getRoute?.query_ir?.relations?.[0]?.local_column).toBe("id");
      expect(getRoute?.query_ir?.relations?.[0]?.foreign_column).toBe("order_id");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
