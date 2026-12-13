package fr.insee.vtl.engine.semantics.aggregation;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;
import static fr.insee.vtl.engine.utils.TypeChecking.assertBasicScalarType;
import static fr.insee.vtl.engine.utils.TypeChecking.assertNumber;

import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.model.AggregationExpression;
import fr.insee.vtl.model.ResolvableExpression;
import fr.insee.vtl.model.exceptions.VtlScriptException;
import fr.insee.vtl.parser.VtlParser;

/** Maps {@link VtlParser.AggrDatasetContext} operators to {@link AggregationExpression}. */
public final class AggregationExpressionFactory {

  private AggregationExpressionFactory() {}

  public static AggregationExpression fromAggrDataset(
      VtlParser.AggrDatasetContext groupFunctionCtx, ResolvableExpression expression) {
    return fromOp(
        groupFunctionCtx.SUM() != null,
        groupFunctionCtx.AVG() != null,
        groupFunctionCtx.COUNT() != null,
        groupFunctionCtx.MAX() != null,
        groupFunctionCtx.MIN() != null,
        groupFunctionCtx.MEDIAN() != null,
        groupFunctionCtx.STDDEV_POP() != null,
        groupFunctionCtx.STDDEV_SAMP() != null,
        groupFunctionCtx.VAR_POP() != null,
        groupFunctionCtx.VAR_SAMP() != null,
        expression,
        groupFunctionCtx.expr(),
        groupFunctionCtx);
  }

  /** Aggregation clause form {@code Me := sum(x)} ({@link VtlParser.AggrCompContext}). */
  public static AggregationExpression fromAggrComp(
      VtlParser.AggrCompContext aggrCompCtx, ResolvableExpression expression) {
    return fromOp(
        aggrCompCtx.SUM() != null,
        aggrCompCtx.AVG() != null,
        aggrCompCtx.COUNT() != null,
        aggrCompCtx.MAX() != null,
        aggrCompCtx.MIN() != null,
        aggrCompCtx.MEDIAN() != null,
        aggrCompCtx.STDDEV_POP() != null,
        aggrCompCtx.STDDEV_SAMP() != null,
        aggrCompCtx.VAR_POP() != null,
        aggrCompCtx.VAR_SAMP() != null,
        expression,
        aggrCompCtx.expr(),
        aggrCompCtx);
  }

  private static AggregationExpression fromOp(
      boolean sum,
      boolean avg,
      boolean count,
      boolean max,
      boolean min,
      boolean median,
      boolean stdDevPop,
      boolean stdDevSamp,
      boolean varPop,
      boolean varSamp,
      ResolvableExpression expression,
      VtlParser.ExprContext exprCtx,
      fr.insee.vtl.antlr.runtime.tree.ParseTree positionCtx) {
    if (sum) {
      return AggregationExpression.sum(assertNumber(expression, exprCtx));
    }
    if (avg) {
      return AggregationExpression.avg(assertNumber(expression, exprCtx));
    }
    if (count) {
      return AggregationExpression.count();
    }
    if (max) {
      return AggregationExpression.max(assertBasicScalarType(expression, exprCtx));
    }
    if (min) {
      return AggregationExpression.min(assertBasicScalarType(expression, exprCtx));
    }
    if (median) {
      return AggregationExpression.median(assertNumber(expression, exprCtx));
    }
    if (stdDevPop) {
      return AggregationExpression.stdDevPop(assertNumber(expression, exprCtx));
    }
    if (stdDevSamp) {
      return AggregationExpression.stdDevSamp(assertNumber(expression, exprCtx));
    }
    if (varPop) {
      return AggregationExpression.varPop(assertNumber(expression, exprCtx));
    }
    if (varSamp) {
      return AggregationExpression.varSamp(assertNumber(expression, exprCtx));
    }
    throw new VtlRuntimeException(
        new VtlScriptException("not implemented", fromContext(positionCtx)));
  }

  public static AggregationExpression countRows() {
    return AggregationExpression.count();
  }
}
