package fr.insee.vtl.engine.visitors;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;

import fr.insee.vtl.engine.semantics.time.TimeAggExpression;
import fr.insee.vtl.engine.visitors.expression.ExpressionVisitor;
import fr.insee.vtl.model.ResolvableExpression;
import fr.insee.vtl.parser.VtlBaseVisitor;
import fr.insee.vtl.parser.VtlParser;

/**
 * Resolves official {@code GROUP ALL} / {@code GROUP ALL time_agg("…")}.
 *
 * <p>Bare {@code GROUP ALL} returns {@code null} (caller groups by every identifier). With {@code
 * time_agg}, returns an unbound {@link TimeAggExpression}.
 */
public class GroupAllVisitor extends VtlBaseVisitor<ResolvableExpression> {

  public GroupAllVisitor(ExpressionVisitor expressionVisitor) {
    // expressionVisitor retained for API stability with GroupingResolver call sites.
  }

  @Override
  public ResolvableExpression visitGroupAll(VtlParser.GroupAllContext ctx) {
    if (ctx.TIME_AGG() == null) {
      return null;
    }
    String period = ctx.STRING_CONSTANT().getText();
    if (period.length() >= 2 && period.startsWith("\"") && period.endsWith("\"")) {
      period = period.substring(1, period.length() - 1);
    }
    return new TimeAggExpression(period, fromContext(ctx));
  }
}
