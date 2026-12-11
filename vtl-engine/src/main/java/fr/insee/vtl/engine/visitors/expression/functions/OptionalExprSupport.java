package fr.insee.vtl.engine.visitors.expression.functions;

import fr.insee.vtl.engine.visitors.expression.ExpressionVisitor;
import fr.insee.vtl.model.Positioned;
import fr.insee.vtl.model.ResolvableExpression;
import fr.insee.vtl.parser.VtlParser;

/** Resolve grammar {@code optionalExpr} ({@code expr} or {@code _}). */
final class OptionalExprSupport {

  private OptionalExprSupport() {}

  /**
   * When the optional argument is absent or {@code _}, return {@code whenOmitted}; otherwise visit
   * the nested expression.
   */
  static <T> ResolvableExpression resolve(
      VtlParser.OptionalExprContext optional,
      ExpressionVisitor exprVisitor,
      Positioned position,
      Class<T> type,
      T whenOmitted) {
    if (optional == null || optional.OPTIONAL() != null) {
      return ResolvableExpression.withType(type).withPosition(position).using(c -> whenOmitted);
    }
    return exprVisitor.visit(optional.expr());
  }
}
