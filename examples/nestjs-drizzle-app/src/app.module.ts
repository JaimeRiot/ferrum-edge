import { DynamicModule, Module } from "@nestjs/common";
import { FerrumEdgeModule } from "@ferrum-edge/nestjs";
import { drizzle } from "drizzle-orm/node-postgres";
import type { Pool } from "pg";
import * as schema from "./schema.js";
import { DRIZZLE_DB, OrdersController, PG_POOL } from "./orders.controller.js";
import { JwtAuthGuard } from "./jwt.guard.js";

@Module({})
export class AppModule {
  static register(pool: Pool): DynamicModule {
    const db = drizzle(pool, { schema });
    return {
      module: AppModule,
      imports: [FerrumEdgeModule.forRoot({ serviceName: "nestjs-drizzle-demo" })],
      controllers: [OrdersController],
      providers: [
        JwtAuthGuard,
        { provide: PG_POOL, useValue: pool },
        { provide: DRIZZLE_DB, useValue: db },
      ],
    };
  }
}
