import ts from "typescript";
import type { FieldRule, FieldType } from "@ferrum-edge/core";

export function extractDtoValidationMap(program: ts.Program): Map<string, FieldRule[]> {
  const dtoMap = new Map<string, FieldRule[]>();

  for (const sf of program.getSourceFiles()) {
    if (sf.isDeclarationFile) continue;
    visitDtoNode(sf, sf, dtoMap);
  }
  return dtoMap;
}

function visitDtoNode(node: ts.Node, sf: ts.SourceFile, dtoMap: Map<string, FieldRule[]>) {
  if (ts.isClassDeclaration(node) && node.name) {
    const rules: FieldRule[] = [];
    for (const member of node.members) {
      if (!ts.isPropertyDeclaration(member) || !ts.isIdentifier(member.name)) continue;
      const decorators = ts.getDecorators(member);
      if (!decorators || decorators.length === 0) continue;

      const rule = parsePropertyDecorators(member.name.text, member, decorators, sf);
      if (rule) {
        rules.push(rule);
      }
    }
    if (rules.length > 0) {
      dtoMap.set(node.name.text, rules);
    }
  }
  ts.forEachChild(node, (c) => visitDtoNode(c, sf, dtoMap));
}

function parsePropertyDecorators(
  name: string,
  member: ts.PropertyDeclaration,
  decorators: readonly ts.Decorator[],
  sf: ts.SourceFile,
): FieldRule | null {
  let fieldType: FieldType = inferTypeFromTs(member.type, sf);
  let required = !member.questionToken;
  let min: number | null = null;
  let max: number | null = null;
  let minLen: number | null = null;
  let maxLen: number | null = null;
  let pattern: string | null = null;

  for (const dec of decorators) {
    if (!ts.isCallExpression(dec.expression)) continue;
    const decName = dec.expression.expression.getText(sf);
    const args = dec.expression.arguments;

    switch (decName) {
      case "IsOptional":
        required = false;
        break;
      case "IsNotEmpty":
        required = true;
        break;
      case "IsInt":
        fieldType = "int";
        break;
      case "IsNumber":
        fieldType = "float";
        break;
      case "IsBoolean":
        fieldType = "bool";
        break;
      case "IsUUID":
        fieldType = "uuid";
        break;
      case "IsISO8601":
      case "IsDateString":
        fieldType = "iso_date";
        break;
      case "IsString":
        fieldType = "string";
        break;
      case "Min":
        if (args[0] && ts.isNumericLiteral(args[0])) min = Number(args[0].text);
        break;
      case "Max":
        if (args[0] && ts.isNumericLiteral(args[0])) max = Number(args[0].text);
        break;
      case "MinLength":
        if (args[0] && ts.isNumericLiteral(args[0])) minLen = Number(args[0].text);
        break;
      case "MaxLength":
        if (args[0] && ts.isNumericLiteral(args[0])) maxLen = Number(args[0].text);
        break;
      case "Matches":
        if (args[0] && ts.isRegularExpressionLiteral(args[0])) {
          pattern = args[0].text.slice(1, args[0].text.lastIndexOf("/"));
        }
        break;
      case "IsIn":
        if (args[0] && ts.isArrayLiteralExpression(args[0])) {
          const vals = args[0].elements
            .filter(ts.isStringLiteral)
            .map((e) => e.text);
          if (vals.length > 0) fieldType = { enum: vals };
        }
        break;
    }
  }

  return {
    name,
    field_type: fieldType,
    required,
    min,
    max,
    min_len: minLen,
    max_len: maxLen,
    pattern,
  };
}

function inferTypeFromTs(typeNode: ts.TypeNode | undefined, sf: ts.SourceFile): FieldType {
  if (!typeNode) return "string";
  const text = typeNode.getText(sf);
  if (text === "number") return "float";
  if (text === "boolean") return "bool";
  return "string";
}
