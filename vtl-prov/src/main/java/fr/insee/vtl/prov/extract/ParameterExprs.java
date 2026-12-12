package fr.insee.vtl.prov.extract;

import fr.insee.vtl.parser.VtlParser;

/**
 * Helpers for official VTL 2.1 {@code parameter}: {@code expr | OPTIONAL} (no bare {@code varID} /
 * {@code constant} alternatives).
 */
final class ParameterExprs {

  private ParameterExprs() {}

  /** Bare dataset/scalar name argument, or {@code null}. */
  static String asVarId(VtlParser.ParameterContext parameter) {
    VtlParser.ExprContext expr = asExpr(parameter);
    if (expr instanceof VtlParser.VarIdExprContext varId) {
      return varId.varID().getText();
    }
    return null;
  }

  /** True when the argument is a bare constant expression. */
  static boolean isConstant(VtlParser.ParameterContext parameter) {
    return asExpr(parameter) instanceof VtlParser.ConstantExprContext;
  }

  /** Unwrapped argument expression, or {@code null} for {@code _} / missing. */
  static VtlParser.ExprContext asExpr(VtlParser.ParameterContext parameter) {
    if (parameter == null || parameter.OPTIONAL() != null || parameter.expr() == null) {
      return null;
    }
    return SupportCheckVisitor.unwrap(parameter.expr());
  }
}
