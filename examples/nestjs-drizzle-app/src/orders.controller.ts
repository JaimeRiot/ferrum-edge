import {
  Controller,
  Get,
  Inject,
  NotFoundException,
  Param,
  Post,
  Query,
  Req,
  UseGuards,
} from "@nestjs/common";
import {
  EdgeCache,
  EdgeDirect,
  EdgeInvalidate,
} from "@ferrum-edge/nestjs";
import { eq } from "drizzle-orm";
import type { NodePgDatabase } from "drizzle-orm/node-postgres";
import type { Pool } from "pg";
import * as schema from "./schema.js";
import { orders } from "./schema.js";
import { ListOrdersQueryDto } from "./orders.dto.js";
import { JwtAuthGuard } from "./jwt.guard.js";
import type { AuthRequest } from "./jwt.guard.js";

export const DRIZZLE_DB = "DRIZZLE_DB";
export const PG_POOL = "PG_POOL";

@Controller("api/orders")
@UseGuards(JwtAuthGuard)
export class OrdersController {
  constructor(
    @Inject(DRIZZLE_DB) private readonly db: NodePgDatabase<typeof schema>,
    @Inject(PG_POOL) private readonly pool: Pool,
  ) {}

  /**
   * Phase 1 Edge Cached Proxy route: performs imperative SQL summary aggregation
   * in NestJS on cache miss, cached in Rust Moka and invalidated via Postgres CDC.
   */
  @Get("summary")
  @EdgeCache({
    ttlMs: 30_000,
    dependsOnTables: ["orders", "order_items"],
    tenantClaim: "tenantId",
  })
  async getSummary(
    @Query() query: ListOrdersQueryDto,
    @Req() req: AuthRequest,
  ) {
    const tenantId = req.user?.tenantId ?? "";
    const statusFilter = query.status ?? null;
    const { rows } = await this.pool.query(
      `SELECT o.id, o.status, o.total, COUNT(i.id)::int AS item_count
       FROM orders o
       LEFT JOIN order_items i ON i.order_id = o.id
       WHERE o.tenant_id = $1 AND ($2::text IS NULL OR o.status = $2)
       GROUP BY o.id
       ORDER BY o.id
       LIMIT $3`,
      [tenantId, statusFilter, query.limit ?? 20],
    );
    return { items: rows };
  }

  /**
   * Phase 2 Compiled Direct route: pure Drizzle relational query compiled by
   * @ferrum-edge/adapter-drizzle into Rust LEFT JOIN LATERAL SQL (zero N+1).
   */
  @Get(":id")
  @EdgeDirect({ tenantColumn: "tenant_id" })
  async getOrderById(@Param("id") id: string, @Req() req: AuthRequest) {
    const row = await this.db.query.orders.findFirst({
      where: eq(orders.id, id),
      with: { items: true },
    });
    if (!row || row.tenantId !== req.user?.tenantId) {
      throw new NotFoundException("Resource not found");
    }
    return row;
  }

  /**
   * Mutation route: passes through to NestJS and invalidates cached order views.
   */
  @Post(":id/pay")
  @EdgeInvalidate(["orders"])
  async markPaid(@Param("id") id: string, @Req() req: AuthRequest) {
    const tenantId = req.user?.tenantId ?? "";
    const res = await this.pool.query(
      "UPDATE orders SET status = 'paid' WHERE id = $1 AND tenant_id = $2 RETURNING id, status",
      [id, tenantId],
    );
    if (res.rowCount === 0) {
      throw new NotFoundException("Resource not found");
    }
    return res.rows[0];
  }
}
