import ts from "typescript";
import type { ColumnSelection } from "@ferrum-edge/core";

export interface DrizzleTableDef {
  varName: string;
  dbTableName: string;
  columns: Map<string, ColumnSelection>;
}

export interface DrizzleRelationDef {
  sourceVar: string;
  fieldName: string;
  relationType: "one" | "many";
  targetVar: string;
  localColumn: string;
  foreignColumn: string;
}

export interface DrizzleSchemaGraph {
  tablesByVar: Map<string, DrizzleTableDef>;
  tablesByDbName: Map<string, DrizzleTableDef>;
  relations: DrizzleRelationDef[];
}

const PG_TYPE_MAP: Record<string, string> = {
  uuid: "uuid",
  text: "text",
  varchar: "text",
  char: "text",
  integer: "integer",
  int: "integer",
  serial: "integer",
  bigint: "bigint",
  bigserial: "bigint",
  boolean: "boolean",
  timestamp: "timestamptz",
  date: "date",
  numeric: "numeric",
  decimal: "numeric",
  doublePrecision: "double precision",
  real: "real",
  json: "json",
  jsonb: "jsonb",
};

export function extractDrizzleSchema(program: ts.Program): DrizzleSchemaGraph {
  const tablesByVar = new Map<string, DrizzleTableDef>();
  const tablesByDbName = new Map<string, DrizzleTableDef>();
  const relations: DrizzleRelationDef[] = [];

  for (const sf of program.getSourceFiles()) {
    if (sf.isDeclarationFile) continue;
    visitSchemaNode(sf, sf, tablesByVar, tablesByDbName, relations);
  }

  // Resolve `many()` relations from the inverse `one()` relation's fields/references
  for (const rel of relations) {
    if (rel.relationType === "many") {
      const inverse = relations.find(
        (other) =>
          other.relationType === "one" &&
          other.sourceVar === rel.targetVar &&
          other.targetVar === rel.sourceVar,
      );
      if (inverse) {
        rel.localColumn = inverse.foreignColumn;
        rel.foreignColumn = inverse.localColumn;
      }
    }
  }

  return { tablesByVar, tablesByDbName, relations };
}

function visitSchemaNode(
  node: ts.Node,
  sf: ts.SourceFile,
  tablesByVar: Map<string, DrizzleTableDef>,
  tablesByDbName: Map<string, DrizzleTableDef>,
  relations: DrizzleRelationDef[],
) {
  if (ts.isVariableDeclaration(node) && ts.isIdentifier(node.name) && node.initializer) {
    if (ts.isCallExpression(node.initializer)) {
      const callee = node.initializer.expression.getText(sf);
      if (callee === "pgTable" || callee.endsWith(".pgTable")) {
        const table = parsePgTable(node.name.text, node.initializer, sf);
        if (table) {
          tablesByVar.set(table.varName, table);
          tablesByDbName.set(table.dbTableName, table);
        }
      } else if (callee === "relations" || callee.endsWith(".relations")) {
        const parsed = parseRelationsCall(node.initializer, tablesByVar, sf);
        relations.push(...parsed);
      }
    }
  }
  ts.forEachChild(node, (child) =>
    visitSchemaNode(child, sf, tablesByVar, tablesByDbName, relations),
  );
}

function parsePgTable(
  varName: string,
  call: ts.CallExpression,
  sf: ts.SourceFile,
): DrizzleTableDef | null {
  const [nameArg, colsArg] = call.arguments;
  if (!nameArg || !ts.isStringLiteral(nameArg) || !colsArg || !ts.isObjectLiteralExpression(colsArg)) {
    return null;
  }

  const columns = new Map<string, ColumnSelection>();
  for (const prop of colsArg.properties) {
    if (!ts.isPropertyAssignment(prop) || !ts.isIdentifier(prop.name)) continue;
    const jsonKey = prop.name.text;
    const { dbColumn, pgType } = extractColumnBuilder(jsonKey, prop.initializer, sf);
    columns.set(jsonKey, {
      db_column: dbColumn,
      json_key: jsonKey,
      pg_type: pgType,
    });
  }

  return {
    varName,
    dbTableName: nameArg.text,
    columns,
  };
}

function extractColumnBuilder(
  fallbackName: string,
  expr: ts.Expression,
  sf: ts.SourceFile,
): { dbColumn: string; pgType: string } {
  // Walk chained calls like text('tenant_id').notNull().default('x') down to base call
  let current: ts.Expression = expr;
  while (ts.isCallExpression(current) && ts.isPropertyAccessExpression(current.expression)) {
    current = current.expression.expression;
  }
  if (ts.isCallExpression(current)) {
    const fnName = current.expression.getText(sf);
    const baseFn = fnName.includes(".") ? fnName.split(".").pop() ?? fnName : fnName;
    const pgType = PG_TYPE_MAP[baseFn] ?? "text";
    const firstArg = current.arguments[0];
    const dbColumn =
      firstArg && ts.isStringLiteral(firstArg) ? firstArg.text : fallbackName;
    return { dbColumn, pgType };
  }
  return { dbColumn: fallbackName, pgType: "text" };
}

function parseRelationsCall(
  call: ts.CallExpression,
  tablesByVar: Map<string, DrizzleTableDef>,
  sf: ts.SourceFile,
): DrizzleRelationDef[] {
  const [tableArg, fnArg] = call.arguments;
  if (!tableArg || !ts.isIdentifier(tableArg) || !fnArg || !ts.isArrowFunction(fnArg)) {
    return [];
  }
  const sourceVar = tableArg.text;
  const out: DrizzleRelationDef[] = [];
  let objLit: ts.ObjectLiteralExpression | undefined;

  if (ts.isParenthesizedExpression(fnArg.body) && ts.isObjectLiteralExpression(fnArg.body.expression)) {
    objLit = fnArg.body.expression;
  } else if (ts.isObjectLiteralExpression(fnArg.body)) {
    objLit = fnArg.body;
  }
  if (!objLit) return out;

  for (const prop of objLit.properties) {
    if (!ts.isPropertyAssignment(prop) || !ts.isIdentifier(prop.name)) continue;
    if (!ts.isCallExpression(prop.initializer)) continue;
    const relKind = prop.initializer.expression.getText(sf);
    if (relKind !== "one" && relKind !== "many") continue;

    const targetArg = prop.initializer.arguments[0];
    if (!targetArg || !ts.isIdentifier(targetArg)) continue;
    const targetVar = targetArg.text;

    let localColumn = "id";
    let foreignColumn = `${sourceVar.replace(/s$/, "")}_id`;

    const cfgArg = prop.initializer.arguments[1];
    if (cfgArg && ts.isObjectLiteralExpression(cfgArg)) {
      for (const cfgProp of cfgArg.properties) {
        if (!ts.isPropertyAssignment(cfgProp) || !ts.isIdentifier(cfgProp.name)) continue;
        if (cfgProp.name.text === "fields" && ts.isArrayLiteralExpression(cfgProp.initializer)) {
          const first = cfgProp.initializer.elements[0];
          if (first && ts.isPropertyAccessExpression(first)) {
            const colKey = first.name.text;
            localColumn =
              tablesByVar.get(sourceVar)?.columns.get(colKey)?.db_column ?? colKey;
          }
        }
        if (cfgProp.name.text === "references" && ts.isArrayLiteralExpression(cfgProp.initializer)) {
          const first = cfgProp.initializer.elements[0];
          if (first && ts.isPropertyAccessExpression(first)) {
            const colKey = first.name.text;
            foreignColumn =
              tablesByVar.get(targetVar)?.columns.get(colKey)?.db_column ?? colKey;
          }
        }
      }
    }

    out.push({
      sourceVar,
      fieldName: prop.name.text,
      relationType: relKind,
      targetVar,
      localColumn,
      foreignColumn,
    });
  }

  return out;
}
