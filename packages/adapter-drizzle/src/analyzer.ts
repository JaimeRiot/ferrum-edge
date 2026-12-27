import { dirname, resolve } from "node:path";
import ts from "typescript";
import type {
  CachePolicy,
  FilterNode,
  FilterOp,
  HttpMethod,
  OrderByIr,
  QueryIr,
  RelationIr,
  RolloutPolicy,
  RouteAuthSpec,
  RouteMode,
  RouteSpec,
  ValidationIr,
} from "@ferrum-edge/core";
import { extractDrizzleSchema, DrizzleSchemaGraph, DrizzleTableDef } from "./schema-parser.js";
import { extractDtoValidationMap } from "./dto-parser.js";

export interface AnalyzeProjectOptions {
  tsconfigPath?: string;
  fileNames?: string[];
  globalPrefix?: string;
}

export interface AnalysisReport {
  routes: RouteSpec[];
  summary: {
    total: number;
    compiledDirect: number;
    edgeCachedProxy: number;
    passThrough: number;
  };
}

interface ClassEntry {
  cls: ts.ClassDeclaration;
  sf: ts.SourceFile;
}

type DtoMap = ReturnType<typeof extractDtoValidationMap>;

export function analyzeNestDrizzleProject(
  options: AnalyzeProjectOptions,
): AnalysisReport {
  let fileNames = options.fileNames ?? [];
  let compilerOptions: ts.CompilerOptions = {
    target: ts.ScriptTarget.ES2022,
    module: ts.ModuleKind.NodeNext,
    experimentalDecorators: true,
    emitDecoratorMetadata: true,
  };

  if (options.tsconfigPath) {
    const absTsconfig = resolve(options.tsconfigPath);
    const configFile = ts.readConfigFile(absTsconfig, ts.sys.readFile);
    if (!configFile.error) {
      const parsed = ts.parseJsonConfigFileContent(
        configFile.config,
        ts.sys,
        dirname(absTsconfig),
      );
      fileNames = parsed.fileNames;
      compilerOptions = parsed.options;
    }
  }

  const program = ts.createProgram(fileNames, compilerOptions);
  const schemaGraph = extractDrizzleSchema(program);
  const dtoMap = extractDtoValidationMap(program);
  const classIndex = indexClasses(program);
  const routes: RouteSpec[] = [];

  for (const sf of program.getSourceFiles()) {
    if (sf.isDeclarationFile) continue;
    ts.forEachChild(sf, (node) => {
      if (ts.isClassDeclaration(node)) {
        const ctrlRoutes = analyzeControllerClass(
          node,
          sf,
          schemaGraph,
          dtoMap,
          classIndex,
          options.globalPrefix ?? "",
        );
        routes.push(...ctrlRoutes);
      }
    });
  }

  return {
    routes,
    summary: {
      total: routes.length,
      compiledDirect: routes.filter((r) => r.mode === "COMPILED_DIRECT").length,
      edgeCachedProxy: routes.filter((r) => r.mode === "EDGE_CACHED_PROXY").length,
      passThrough: routes.filter((r) => r.mode === "PASS_THROUGH").length,
    },
  };
}

function indexClasses(program: ts.Program): Map<string, ClassEntry> {
  const map = new Map<string, ClassEntry>();
  for (const sf of program.getSourceFiles()) {
    if (sf.isDeclarationFile) continue;
    ts.forEachChild(sf, (node) => {
      if (ts.isClassDeclaration(node) && node.name) {
        map.set(node.name.text, { cls: node, sf });
      }
    });
  }
  return map;
}

function resolveInjectedServices(
  cls: ts.ClassDeclaration,
  sf: ts.SourceFile,
  classIndex: Map<string, ClassEntry>,
): Map<string, ClassEntry> {
  const services = new Map<string, ClassEntry>();
  for (const member of cls.members) {
    if (!ts.isConstructorDeclaration(member)) continue;
    for (const param of member.parameters) {
      if (!ts.isIdentifier(param.name) || !param.type) continue;
      const typeName = param.type.getText(sf);
      const entry = classIndex.get(typeName);
      if (entry) {
        services.set(param.name.text, entry);
      }
    }
  }
  return services;
}

function resolveTargetExecutionBlock(
  body: ts.Block,
  sf: ts.SourceFile,
  services: Map<string, ClassEntry>,
): { body: ts.Block; sf: ts.SourceFile } {
  // Check if controller delegates to `this.<service>.<method>(...)`
  let delegated: { body: ts.Block; sf: ts.SourceFile } | null = null;
  function visit(node: ts.Node) {
    if (delegated) return;
    if (ts.isCallExpression(node) && ts.isPropertyAccessExpression(node.expression)) {
      const inner = node.expression.expression;
      if (ts.isPropertyAccessExpression(inner) && inner.expression.kind === ts.SyntaxKind.ThisKeyword) {
        const svcEntry = services.get(inner.name.text);
        const methodName = node.expression.name.text;
        if (svcEntry) {
          for (const member of svcEntry.cls.members) {
            if (
              ts.isMethodDeclaration(member) &&
              ts.isIdentifier(member.name) &&
              member.name.text === methodName &&
              member.body
            ) {
              delegated = { body: member.body, sf: svcEntry.sf };
              return;
            }
          }
        }
      }
    }
    ts.forEachChild(node, visit);
  }
  visit(body);
  return delegated ?? { body, sf };
}

function analyzeControllerClass(
  cls: ts.ClassDeclaration,
  sf: ts.SourceFile,
  schema: DrizzleSchemaGraph,
  dtoMap: DtoMap,
  classIndex: Map<string, ClassEntry>,
  globalPrefix: string,
): RouteSpec[] {
  const ctrlDecorators = ts.getDecorators(cls) ?? [];
  const ctrlDec = ctrlDecorators.find((d) => isCallDecorator(d, "Controller", sf));
  if (!ctrlDec) return [];

  const ctrlPrefix = extractFirstStringArg(ctrlDec) ?? "";
  const classAuth = parseGuardsAndRoles(ctrlDecorators, sf);
  const injectedServices = resolveInjectedServices(cls, sf, classIndex);
  const routes: RouteSpec[] = [];
  const className = cls.name?.text ?? "AnonymousController";

  for (const member of cls.members) {
    if (!ts.isMethodDeclaration(member) || !ts.isIdentifier(member.name)) continue;
    const decorators = ts.getDecorators(member) ?? [];
    const httpDec = findHttpDecorator(decorators, sf);
    if (!httpDec) continue;

    const methodName = member.name.text;
    const fullPath = joinPaths(globalPrefix, ctrlPrefix, httpDec.subPath);
    const bypass = decorators.some((d) => isCallDecorator(d, "EdgeBypass", sf));
    const cacheMeta = extractDecoratorObject(decorators, "EdgeCache", sf);
    const invalidateTables = extractStringArrayDecorator(decorators, "EdgeInvalidate", sf);
    const directMeta = extractDecoratorObject(decorators, "EdgeDirect", sf);
    const methodAuth = parseGuardsAndRoles(decorators, sf);
    const auth: RouteAuthSpec = {
      required: classAuth.required || methodAuth.required,
      required_roles: [...new Set([...(classAuth.required_roles ?? []), ...(methodAuth.required_roles ?? [])])],
    };

    const line = sf.getLineAndCharacterOfPosition(member.getStart(sf)).line + 1;
    const location = `${sf.fileName}:${line}`;
    const validationIr = extractMethodValidation(member, dtoMap, sf);

    let mode: RouteMode = "PASS_THROUGH";
    let queryIr: QueryIr | null = null;
    let cachePolicy: CachePolicy | null = null;
    let rollout: RolloutPolicy = { shadow: false, canary_percent: null };
    let reason: string | null = null;

    if (cacheMeta) {
      const swrVal = Number(cacheMeta.swrMs ?? 0);
      cachePolicy = {
        ttl_ms: Number(cacheMeta.ttlMs ?? 5000),
        swr_ms: swrVal > 0 ? swrVal : null,
        vary_headers: Array.isArray(cacheMeta.varyHeaders) ? (cacheMeta.varyHeaders as string[]) : [],
        vary_claims: Array.isArray(cacheMeta.varyClaims) ? (cacheMeta.varyClaims as string[]) : [],
        depends_on_tables: Array.isArray(cacheMeta.dependsOnTables)
          ? (cacheMeta.dependsOnTables as string[])
          : [],
        scope_by_user: Boolean(cacheMeta.scopeByUser ?? false),
        tenant_claim: typeof cacheMeta.tenantClaim === "string" ? cacheMeta.tenantClaim : null,
      };
    }

    if (bypass) {
      mode = "PASS_THROUGH";
      reason = `${location}: Marked with @EdgeBypass()`;
    } else if (httpDec.method !== "GET" && httpDec.method !== "HEAD") {
      mode = "PASS_THROUGH";
      reason = `${location}: Mutation endpoint stays on NestJS upstream`;
    } else if (member.body) {
      // Try controller body first, then delegated service method if any
      const directInCtrl = extractDrizzleQueryFromBody(member.body, schema, directMeta, sf);
      const targetExec = directInCtrl
        ? { body: member.body, sf, query: directInCtrl }
        : (() => {
            const resolved = resolveTargetExecutionBlock(member.body!, sf, injectedServices);
            const svcQuery =
              resolved.body !== member.body
                ? extractDrizzleQueryFromBody(resolved.body, schema, directMeta, resolved.sf)
                : null;
            return { body: resolved.body, sf: resolved.sf, query: svcQuery };
          })();

      if (targetExec.query && !hasImperativeSideEffects(targetExec.body, targetExec.sf)) {
        mode = "COMPILED_DIRECT";
        queryIr = targetExec.query;
        rollout = {
          shadow: Boolean(directMeta?.shadow ?? false),
          canary_percent:
            typeof directMeta?.canaryPercent === "number" && directMeta.canaryPercent < 100
              ? directMeta.canaryPercent
              : null,
        };
      } else if (cachePolicy) {
        mode = "EDGE_CACHED_PROXY";
        reason = `${location}: Cached at edge proxy (controller/service logic not pure Drizzle AST)`;
      } else {
        mode = "PASS_THROUGH";
        reason = `${location}: No pure Drizzle query or @EdgeCache policy found`;
      }
    }

    routes.push({
      id: `${className}.${methodName}`,
      method: httpDec.method,
      path_pattern: fullPath,
      mode,
      auth,
      cache_policy: cachePolicy,
      invalidate_tables: invalidateTables,
      validation_ir: validationIr,
      query_ir: queryIr,
      rollout,
      reason,
    });
  }

  return routes;
}

function extractMethodValidation(
  member: ts.MethodDeclaration,
  dtoMap: DtoMap,
  sf: ts.SourceFile,
): ValidationIr | null {
  const params: ValidationIr["params"] = [];
  const query: ValidationIr["query"] = [];

  for (const param of member.parameters) {
    const decs = ts.getDecorators(param) ?? [];
    for (const dec of decs) {
      if (!ts.isCallExpression(dec.expression)) continue;
      const decName = dec.expression.expression.getText(sf);
      const argName = extractFirstStringArg(dec);
      const pipeText = dec.expression.arguments
        .slice(1)
        .map((a) => a.getText(sf))
        .join(" ");
      const typeName = param.type?.getText(sf);

      if (decName === "Param") {
        if (argName) {
          let fieldType: ValidationIr["params"][number]["field_type"] =
            typeName === "number" ? "int" : "string";
          if (pipeText.includes("ParseUUIDPipe")) fieldType = "uuid";
          else if (pipeText.includes("ParseIntPipe")) fieldType = "int";
          params.push({
            name: argName,
            field_type: fieldType,
            required: true,
          });
        } else if (typeName && dtoMap.has(typeName)) {
          params.push(...(dtoMap.get(typeName) ?? []));
        }
      } else if (decName === "Query") {
        if (argName) {
          let fieldType: ValidationIr["query"][number]["field_type"] =
            typeName === "number" ? "int" : typeName === "boolean" ? "bool" : "string";
          if (pipeText.includes("ParseIntPipe")) fieldType = "int";
          else if (pipeText.includes("ParseBoolPipe")) fieldType = "bool";
          query.push({
            name: argName,
            field_type: fieldType,
            required: false,
          });
        } else if (typeName && dtoMap.has(typeName)) {
          query.push(...(dtoMap.get(typeName) ?? []));
        }
      }
    }
  }

  if (params.length === 0 && query.length === 0) return null;
  return { params, query };
}

function extractDrizzleQueryFromBody(
  body: ts.Block,
  schema: DrizzleSchemaGraph,
  directMeta: Record<string, unknown> | null,
  sf: ts.SourceFile,
): QueryIr | null {
  let found: QueryIr | null = null;

  function visit(node: ts.Node) {
    if (found) return;
    if (ts.isCallExpression(node) && ts.isPropertyAccessExpression(node.expression)) {
      const fnName = node.expression.name.text;
      // Pattern 1: db.query.<table>.findMany(...) or .findFirst(...)
      if (fnName === "findMany" || fnName === "findFirst") {
        const targetExpr = node.expression.expression;
        if (ts.isPropertyAccessExpression(targetExpr)) {
          const tableKey = targetExpr.name.text;
          const tableDef =
            schema.tablesByVar.get(tableKey) ?? schema.tablesByDbName.get(tableKey);
          if (tableDef) {
            const opts = node.arguments[0];
            found = buildQueryIrFromDrizzleQueryApi(
              tableDef,
              fnName === "findFirst",
              opts,
              schema,
              directMeta,
              sf,
            );
            return;
          }
        }
      }
    }

    // Pattern 2: db.select(...).from(table).where(...).orderBy(...).limit(...).offset(...)
    if (ts.isCallExpression(node) && !found) {
      const selectIr = tryParseSelectChain(node, schema, directMeta, sf);
      if (selectIr) {
        found = selectIr;
        return;
      }
    }

    ts.forEachChild(node, visit);
  }

  visit(body);
  return found;
}

function tryParseSelectChain(
  expr: ts.CallExpression,
  schema: DrizzleSchemaGraph,
  directMeta: Record<string, unknown> | null,
  sf: ts.SourceFile,
): QueryIr | null {
  const chain: Array<{ method: string; args: readonly ts.Expression[] }> = [];
  let current: ts.Expression = expr;
  while (ts.isCallExpression(current) && ts.isPropertyAccessExpression(current.expression)) {
    chain.unshift({ method: current.expression.name.text, args: current.arguments });
    current = current.expression.expression;
  }

  const selectIdx = chain.findIndex((c) => c.method === "select");
  const fromIdx = chain.findIndex((c) => c.method === "from");
  if (selectIdx < 0 || fromIdx <= selectIdx) return null;

  const fromTableArg = chain[fromIdx].args[0];
  if (!fromTableArg || !ts.isIdentifier(fromTableArg)) return null;
  const table = schema.tablesByVar.get(fromTableArg.text);
  if (!table) return null;

  const filters: FilterNode[] = [];
  const orderBy: OrderByIr[] = [];
  let limit: QueryIr["limit"] = null;
  let offset: QueryIr["offset"] = null;

  for (const step of chain.slice(fromIdx + 1)) {
    if (step.method === "where" && step.args[0]) {
      extractFilters(step.args[0], table, filters, sf);
    } else if (step.method === "orderBy") {
      for (const arg of step.args) {
        extractOrderByExpr(arg, table, orderBy, sf);
      }
    } else if (step.method === "limit" && step.args[0]) {
      limit = parseLimitExpr(step.args[0]);
    } else if (step.method === "offset" && step.args[0]) {
      offset = parseOffsetExpr(step.args[0]);
    }
  }

  return {
    root_table: table.dbTableName,
    single: false,
    columns: Array.from(table.columns.values()),
    filters,
    relations: [],
    order_by: orderBy,
    limit,
    offset,
    tenant_column:
      typeof directMeta?.tenantColumn === "string" ? directMeta.tenantColumn : null,
    include_total_count: false,
    response_envelope: null,
  };
}

function buildQueryIrFromDrizzleQueryApi(
  table: DrizzleTableDef,
  single: boolean,
  optsArg: ts.Expression | undefined,
  schema: DrizzleSchemaGraph,
  directMeta: Record<string, unknown> | null,
  sf: ts.SourceFile,
): QueryIr {
  const columns = Array.from(table.columns.values());
  const filters: FilterNode[] = [];
  const relations: RelationIr[] = [];
  const orderBy: OrderByIr[] = [];
  let limit: QueryIr["limit"] = single ? { kind: "fixed", value: 1 } : null;
  let offset: QueryIr["offset"] = null;

  if (optsArg && ts.isObjectLiteralExpression(optsArg)) {
    for (const prop of optsArg.properties) {
      if (!ts.isPropertyAssignment(prop) || !ts.isIdentifier(prop.name)) continue;
      const key = prop.name.text;
      if (key === "limit") {
        limit = parseLimitExpr(prop.initializer) ?? limit;
      } else if (key === "offset") {
        offset = parseOffsetExpr(prop.initializer) ?? offset;
      } else if (key === "orderBy") {
        extractOrderByExpr(prop.initializer, table, orderBy, sf);
      } else if (key === "with" && ts.isObjectLiteralExpression(prop.initializer)) {
        for (const relProp of prop.initializer.properties) {
          if (!ts.isPropertyAssignment(relProp) || !ts.isIdentifier(relProp.name)) continue;
          const relName = relProp.name.text;
          const relDef = schema.relations.find(
            (r) => r.sourceVar === table.varName && r.fieldName === relName,
          );
          if (relDef) {
            const targetTable = schema.tablesByVar.get(relDef.targetVar);
            if (targetTable) {
              relations.push({
                json_key: relName,
                target_table: targetTable.dbTableName,
                relation_type: relDef.relationType,
                local_column: relDef.localColumn,
                foreign_column: relDef.foreignColumn,
                columns: Array.from(targetTable.columns.values()),
                order_by: [],
                limit: null,
              });
            }
          }
        }
      } else if (key === "where") {
        extractFilters(prop.initializer, table, filters, sf);
      }
    }
  }

  const tenantColumn =
    typeof directMeta?.tenantColumn === "string" ? directMeta.tenantColumn : null;

  return {
    root_table: table.dbTableName,
    single,
    columns,
    filters,
    relations,
    order_by: orderBy,
    limit,
    offset,
    tenant_column: tenantColumn,
    include_total_count: false,
    response_envelope: null,
  };
}

function parseLimitExpr(expr: ts.Expression): QueryIr["limit"] {
  if (ts.isNumericLiteral(expr)) {
    return { kind: "fixed", value: Number(expr.text) };
  }
  if (ts.isPropertyAccessExpression(expr)) {
    return { kind: "query", name: expr.name.text, default: 20, max: 100 };
  }
  if (ts.isIdentifier(expr)) {
    return { kind: "query", name: expr.text, default: 20, max: 100 };
  }
  return null;
}

function parseOffsetExpr(expr: ts.Expression): QueryIr["offset"] {
  if (ts.isNumericLiteral(expr)) {
    return { kind: "fixed", value: Number(expr.text) };
  }
  if (ts.isPropertyAccessExpression(expr)) {
    return { kind: "query", name: expr.name.text, default: 0 };
  }
  if (ts.isIdentifier(expr)) {
    return { kind: "query", name: expr.text, default: 0 };
  }
  return null;
}

const DRIZZLE_OP_MAP: Record<string, FilterOp> = {
  eq: "eq",
  ne: "ne",
  gt: "gt",
  gte: "gte",
  lt: "lt",
  lte: "lte",
  ilike: "ilike",
  inArray: "in",
};

function extractFilters(
  expr: ts.Expression,
  table: DrizzleTableDef,
  out: FilterNode[],
  sf: ts.SourceFile,
) {
  if (!ts.isCallExpression(expr)) return;
  const rawFn = expr.expression.getText(sf);
  const fn = rawFn.includes(".") ? rawFn.split(".").pop() ?? rawFn : rawFn;

  if (fn === "and") {
    for (const arg of expr.arguments) {
      extractFilters(arg, table, out, sf);
    }
    return;
  }

  if (fn === "isNull" && expr.arguments[0] && ts.isPropertyAccessExpression(expr.arguments[0])) {
    const colKey = expr.arguments[0].name.text;
    const dbCol = table.columns.get(colKey)?.db_column ?? colKey;
    out.push({ column: dbCol, op: "is_null", value: { kind: "literal", value: null } });
    return;
  }

  const op = DRIZZLE_OP_MAP[fn];
  if (op && expr.arguments.length === 2) {
    const colExpr = expr.arguments[0];
    const valExpr = expr.arguments[1];
    if (ts.isPropertyAccessExpression(colExpr)) {
      const colKey = colExpr.name.text;
      const dbCol = table.columns.get(colKey)?.db_column ?? colKey;
      if (ts.isIdentifier(valExpr)) {
        out.push({
          column: dbCol,
          op,
          value: { kind: "param", name: valExpr.text },
        });
      } else if (ts.isPropertyAccessExpression(valExpr)) {
        out.push({
          column: dbCol,
          op,
          value: { kind: "query", name: valExpr.name.text },
        });
      } else if (ts.isStringLiteral(valExpr) || ts.isNumericLiteral(valExpr)) {
        out.push({
          column: dbCol,
          op,
          value: {
            kind: "literal",
            value: ts.isNumericLiteral(valExpr) ? Number(valExpr.text) : valExpr.text,
          },
        });
      }
    }
  }
}

function extractOrderByExpr(
  expr: ts.Expression,
  table: DrizzleTableDef,
  out: OrderByIr[],
  sf: ts.SourceFile,
) {
  if (ts.isArrayLiteralExpression(expr)) {
    for (const el of expr.elements) {
      extractOrderByExpr(el, table, out, sf);
    }
    return;
  }
  if (ts.isArrowFunction(expr)) {
    const body = ts.isParenthesizedExpression(expr.body) ? expr.body.expression : expr.body;
    if (ts.isExpression(body)) {
      extractOrderByExpr(body, table, out, sf);
    }
    return;
  }
  if (ts.isCallExpression(expr)) {
    const rawFn = expr.expression.getText(sf);
    const fn = rawFn.includes(".") ? rawFn.split(".").pop() ?? rawFn : rawFn;
    if ((fn === "asc" || fn === "desc") && expr.arguments[0] && ts.isPropertyAccessExpression(expr.arguments[0])) {
      const colKey = expr.arguments[0].name.text;
      const dbCol = table.columns.get(colKey)?.db_column ?? colKey;
      out.push({
        column: dbCol,
        direction: fn === "desc" ? "DESC" : "ASC",
      });
    }
  }
}

function hasImperativeSideEffects(body: ts.Block, sf: ts.SourceFile): boolean {
  let unsafe = false;
  const forbiddenPatterns = [
    "fetch(",
    "axios",
    ".insert(",
    ".update(",
    ".delete(",
    ".execute(",
    "$executeRaw",
    "$queryRaw",
    ".emit(",
    ".publish(",
    ".send(",
    ".save(",
    ".create(",
    ".remove(",
    ".post(",
    ".put(",
    ".patch(",
  ];

  function scan(node: ts.Node) {
    if (unsafe) return;
    if (
      ts.isForStatement(node) ||
      ts.isForOfStatement(node) ||
      ts.isForInStatement(node) ||
      ts.isWhileStatement(node) ||
      ts.isDoStatement(node)
    ) {
      unsafe = true;
      return;
    }
    if (ts.isCallExpression(node)) {
      const text = node.expression.getText(sf);
      if (
        forbiddenPatterns.some((pat) => text.includes(pat) || text.startsWith(pat.replace("(", "")))
      ) {
        unsafe = true;
        return;
      }
      // Reject raw pool/client `.query(...)` calls (Drizzle uses `db.query.<table>.findMany`)
      if (text.endsWith(".query")) {
        unsafe = true;
        return;
      }
    }
    ts.forEachChild(node, scan);
  }
  scan(body);
  return unsafe;
}

function findHttpDecorator(
  decorators: readonly ts.Decorator[],
  sf: ts.SourceFile,
): { method: HttpMethod; subPath: string } | null {
  const map: Record<string, HttpMethod> = {
    Get: "GET",
    Head: "HEAD",
    Post: "POST",
    Put: "PUT",
    Patch: "PATCH",
    Delete: "DELETE",
    Options: "OPTIONS",
  };
  for (const dec of decorators) {
    if (!ts.isCallExpression(dec.expression)) continue;
    const name = dec.expression.expression.getText(sf);
    if (name in map) {
      return {
        method: map[name],
        subPath: extractFirstStringArg(dec) ?? "",
      };
    }
  }
  return null;
}

function parseGuardsAndRoles(decorators: readonly ts.Decorator[], sf: ts.SourceFile): RouteAuthSpec {
  const required = decorators.some((d) => isCallDecorator(d, "UseGuards", sf));
  const required_roles = extractStringArrayDecorator(decorators, "Roles", sf);
  return { required, required_roles };
}

function isCallDecorator(dec: ts.Decorator, name: string, sf: ts.SourceFile): boolean {
  return (
    ts.isCallExpression(dec.expression) &&
    dec.expression.expression.getText(sf) === name
  );
}

function extractFirstStringArg(dec: ts.Decorator): string | null {
  if (!ts.isCallExpression(dec.expression)) return null;
  const first = dec.expression.arguments[0];
  return first && ts.isStringLiteral(first) ? first.text : null;
}

function extractStringArrayDecorator(
  decorators: readonly ts.Decorator[],
  name: string,
  sf: ts.SourceFile,
): string[] {
  for (const dec of decorators) {
    if (!isCallDecorator(dec, name, sf) || !ts.isCallExpression(dec.expression)) continue;
    const first = dec.expression.arguments[0];
    if (first && ts.isArrayLiteralExpression(first)) {
      return first.elements.filter(ts.isStringLiteral).map((e) => e.text);
    }
  }
  return [];
}

function extractDecoratorObject(
  decorators: readonly ts.Decorator[],
  name: string,
  sf: ts.SourceFile,
): Record<string, unknown> | null {
  for (const dec of decorators) {
    if (!isCallDecorator(dec, name, sf) || !ts.isCallExpression(dec.expression)) continue;
    const first = dec.expression.arguments[0];
    if (!first || !ts.isObjectLiteralExpression(first)) return {};
    const out: Record<string, unknown> = {};
    for (const prop of first.properties) {
      if (!ts.isPropertyAssignment(prop) || !ts.isIdentifier(prop.name)) continue;
      out[prop.name.text] = evalLiteral(prop.initializer);
    }
    return out;
  }
  return null;
}

function evalLiteral(expr: ts.Expression): unknown {
  if (ts.isStringLiteral(expr)) return expr.text;
  if (ts.isNumericLiteral(expr)) return Number(expr.text);
  if (expr.kind === ts.SyntaxKind.TrueKeyword) return true;
  if (expr.kind === ts.SyntaxKind.FalseKeyword) return false;
  if (ts.isArrayLiteralExpression(expr)) {
    return expr.elements.map(evalLiteral);
  }
  return undefined;
}

function joinPaths(...parts: string[]): string {
  const cleaned = parts
    .map((p) => p.trim().replace(/^\/+|\/+$/g, ""))
    .filter((p) => p.length > 0);
  return `/${cleaned.join("/")}`;
}
