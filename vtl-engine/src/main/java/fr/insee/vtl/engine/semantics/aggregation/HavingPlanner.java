package fr.insee.vtl.engine.semantics.aggregation;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;

import fr.insee.vtl.engine.visitors.expression.ConstantVisitor;
import fr.insee.vtl.model.AggregationExpression;
import fr.insee.vtl.model.DatasetExpression;
import fr.insee.vtl.model.ProcessingEngine;
import fr.insee.vtl.model.ResolvableExpression;
import fr.insee.vtl.model.Structured;
import fr.insee.vtl.parser.VtlBaseVisitor;
import fr.insee.vtl.parser.VtlParser;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Plans {@code having} for aggregate invocation / aggr clause: materializes having aggregates as
 * temporary columns, builds a row filter against those columns, then drops the temps.
 */
public final class HavingPlanner {

  private HavingPlanner() {}

  public record Plan(
      Map<String, AggregationExpression> extraCollectors,
      ResolvableExpression predicate,
      List<String> temporaryColumns) {}

  public static Plan plan(
      VtlParser.HavingClauseContext havingClause,
      Structured.DataStructure inputStructure,
      Map<String, AggregationExpression> existingCollectors) {
    if (havingClause == null) {
      return new Plan(Map.of(), null, List.of());
    }
    Map<String, AggregationExpression> extras = new LinkedHashMap<>();
    HavingExprVisitor visitor = new HavingExprVisitor(inputStructure, existingCollectors, extras);
    ResolvableExpression predicate = visitor.visit(havingClause.expr());
    return new Plan(Map.copyOf(extras), predicate, List.copyOf(extras.keySet()));
  }

  public static DatasetExpression apply(
      DatasetExpression aggregated, Plan plan, ProcessingEngine engine) {
    if (plan.predicate() == null) {
      return aggregated;
    }
    DatasetExpression filtered = engine.executeFilter(aggregated, plan.predicate(), "having");
    if (plan.temporaryColumns().isEmpty()) {
      return filtered;
    }
    List<String> keep =
        filtered.getColumnNames().stream()
            .filter(name -> !plan.temporaryColumns().contains(name))
            .toList();
    return engine.executeProject(filtered, keep);
  }

  /**
   * Rewrites having aggregates to column refs. {@code count()} maps to the count measure when
   * present; other aggregates are registered as {@code __having_N} collectors on the input
   * measures.
   */
  private static final class HavingExprVisitor extends VtlBaseVisitor<ResolvableExpression> {

    private final Structured.DataStructure inputStructure;
    private final Map<String, AggregationExpression> existingCollectors;
    private final Map<String, AggregationExpression> extras;
    private final ConstantVisitor constants = new ConstantVisitor();
    private int nextTemp;

    HavingExprVisitor(
        Structured.DataStructure inputStructure,
        Map<String, AggregationExpression> existingCollectors,
        Map<String, AggregationExpression> extras) {
      this.inputStructure = inputStructure;
      this.existingCollectors = existingCollectors;
      this.extras = extras;
      this.nextTemp = 0;
    }

    @Override
    public ResolvableExpression visitCountAggrComp(VtlParser.CountAggrCompContext ctx) {
      String countName = AggregationNames.COUNT_MEASURE;
      if (existingCollectors.containsKey(countName) || extras.containsKey(countName)) {
        return AggregationColumnReferences.countMeasure(fromContext(ctx));
      }
      String temp = nextTempName();
      extras.put(temp, AggregationExpression.count());
      return AggregationColumnReferences.columnReference(fromContext(ctx), temp, Long.class);
    }

    @Override
    public ResolvableExpression visitAggrComp(VtlParser.AggrCompContext ctx) {
      String measureName = ctx.expr().getText();
      ResolvableExpression measureExpr = measureReference(ctx.expr());
      AggregationExpression agg = AggregationExpressionFactory.fromAggrComp(ctx, measureExpr);
      String temp = nextTempName(measureName);
      extras.put(temp, agg);
      return AggregationColumnReferences.columnReference(
          fromContext(ctx), temp, (Class<?>) agg.getType());
    }

    @Override
    public ResolvableExpression visitAggrDataset(VtlParser.AggrDatasetContext ctx) {
      if (ctx.groupingClause() != null || ctx.havingClause() != null) {
        throw new UnsupportedOperationException(
            "having aggregates with nested grouping/having are not supported");
      }
      String measureName = ctx.expr().getText();
      ResolvableExpression measureExpr = measureReference(ctx.expr());
      AggregationExpression agg = AggregationExpressionFactory.fromAggrDataset(ctx, measureExpr);
      // Spark convertAggregation uses the map key as the source column; encode source in the key.
      String temp = nextTempName(measureName);
      extras.put(temp, agg);
      return AggregationColumnReferences.columnReference(
          fromContext(ctx), temp, (Class<?>) agg.getType());
    }

    @Override
    public ResolvableExpression visitComparisonExpr(VtlParser.ComparisonExprContext ctx) {
      ResolvableExpression left = visit(ctx.left);
      ResolvableExpression right = visit(ctx.right);
      String op = ctx.op.getText();
      return ResolvableExpression.withType(Boolean.class)
          .withPosition(fromContext(ctx))
          .using(
              c -> {
                Object l = left.resolve(c);
                Object r = right.resolve(c);
                if (l == null || r == null) {
                  return null;
                }
                int cmp = compareNumbers(l, r);
                return switch (op) {
                  case "=" -> cmp == 0;
                  case "<>" -> cmp != 0;
                  case "<" -> cmp < 0;
                  case ">" -> cmp > 0;
                  case "<=" -> cmp <= 0;
                  case ">=" -> cmp >= 0;
                  default -> throw new UnsupportedOperationException("unknown comparison " + op);
                };
              });
    }

    @Override
    public ResolvableExpression visitBooleanExpr(VtlParser.BooleanExprContext ctx) {
      ResolvableExpression left = visit(ctx.left);
      ResolvableExpression right = visit(ctx.right);
      String op = ctx.op.getText();
      return ResolvableExpression.withType(Boolean.class)
          .withPosition(fromContext(ctx))
          .using(
              c -> {
                Boolean l = (Boolean) left.resolve(c);
                Boolean r = (Boolean) right.resolve(c);
                if (l == null || r == null) {
                  return null;
                }
                return "and".equalsIgnoreCase(op) ? l && r : l || r;
              });
    }

    @Override
    public ResolvableExpression visitUnaryExpr(VtlParser.UnaryExprContext ctx) {
      if (ctx.NOT() != null) {
        ResolvableExpression inner = visit(ctx.right);
        return ResolvableExpression.withType(Boolean.class)
            .withPosition(fromContext(ctx))
            .using(
                c -> {
                  Boolean v = (Boolean) inner.resolve(c);
                  return v == null ? null : !v;
                });
      }
      return visit(ctx.right);
    }

    @Override
    public ResolvableExpression visitConstant(VtlParser.ConstantContext ctx) {
      return constants.visit(ctx);
    }

    @Override
    public ResolvableExpression visitVarIdExpr(VtlParser.VarIdExprContext ctx) {
      String name = ctx.getText();
      Structured.Component component = inputStructure.get(name);
      Class<?> type = component != null ? component.getType() : Object.class;
      return AggregationColumnReferences.columnReference(fromContext(ctx), name, type);
    }

    @Override
    public ResolvableExpression visitParenthesisExpr(VtlParser.ParenthesisExprContext ctx) {
      return visit(ctx.expr());
    }

    @Override
    protected ResolvableExpression aggregateResult(
        ResolvableExpression aggregate, ResolvableExpression nextResult) {
      return nextResult != null ? nextResult : aggregate;
    }

    private ResolvableExpression measureReference(VtlParser.ExprContext expr) {
      ResolvableExpression resolved = visit(expr);
      if (resolved != null) {
        return resolved;
      }
      throw new IllegalStateException("having aggregate measure not resolved: " + expr.getText());
    }

    private String nextTempName() {
      return "__having_" + (nextTemp++);
    }

    /** {@code __having_N__src_<measure>} so Spark can aggregate {@code measure} into this alias. */
    private String nextTempName(String sourceMeasure) {
      return nextTempName() + "__src_" + sourceMeasure;
    }

    private static int compareNumbers(Object left, Object right) {
      double l = ((Number) left).doubleValue();
      double r = ((Number) right).doubleValue();
      return Double.compare(l, r);
    }
  }
}
