import { createHmac } from "node:crypto";
import {
  CanActivate,
  ExecutionContext,
  Injectable,
  UnauthorizedException,
} from "@nestjs/common";

export const DEMO_JWT_SECRET = "ferrum-demo-hs256-secret";

export interface AuthRequest {
  headers: Record<string, string | string[] | undefined>;
  user?: { sub: string; tenantId: string };
}

@Injectable()
export class JwtAuthGuard implements CanActivate {
  canActivate(context: ExecutionContext): boolean {
    const req = context.switchToHttp().getRequest<AuthRequest>();
    const raw = req.headers.authorization;
    const header = Array.isArray(raw) ? raw[0] : raw;
    if (!header || !header.startsWith("Bearer ")) {
      throw new UnauthorizedException("Missing Bearer token");
    }
    const token = header.slice(7).trim();
    const parts = token.split(".");
    if (parts.length !== 3) {
      throw new UnauthorizedException("Invalid JWT format");
    }
    const [h, b, sig] = parts;
    const expected = createHmac("sha256", DEMO_JWT_SECRET)
      .update(`${h}.${b}`)
      .digest("base64url");
    if (sig !== expected) {
      throw new UnauthorizedException("Invalid JWT signature");
    }
    const payload = JSON.parse(Buffer.from(b, "base64url").toString("utf8")) as {
      sub?: string;
      tenantId?: string;
      exp?: number;
    };
    if (payload.exp && payload.exp < Math.floor(Date.now() / 1000)) {
      throw new UnauthorizedException("JWT expired");
    }
    req.user = {
      sub: payload.sub ?? "anonymous",
      tenantId: payload.tenantId ?? "",
    };
    return true;
  }
}
