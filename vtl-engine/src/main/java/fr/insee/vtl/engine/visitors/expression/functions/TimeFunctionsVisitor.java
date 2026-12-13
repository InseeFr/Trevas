package fr.insee.vtl.engine.visitors.expression.functions;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;

import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.engine.semantics.time.TimeExecutor;
import fr.insee.vtl.engine.visitors.expression.ExpressionVisitor;
import fr.insee.vtl.model.ProcessingEngine;
import fr.insee.vtl.model.ResolvableExpression;
import fr.insee.vtl.model.exceptions.VtlScriptException;
import fr.insee.vtl.parser.VtlBaseVisitor;
import fr.insee.vtl.parser.VtlParser;
import java.util.List;

/** Visitor dispatch for time expressions; orchestration lives in {@link TimeExecutor}. */
public class TimeFunctionsVisitor extends VtlBaseVisitor<ResolvableExpression> {

  private final GenericFunctionsVisitor genericFunctionsVisitor;
  private final ExpressionVisitor expressionVisitor;
  private final ProcessingEngine processingEngine;

  public TimeFunctionsVisitor(
      GenericFunctionsVisitor genericFunctionsVisitor,
      ExpressionVisitor expressionVisitor,
      ProcessingEngine processingEngine) {
    this.genericFunctionsVisitor = genericFunctionsVisitor;
    this.expressionVisitor = expressionVisitor;
    this.processingEngine = processingEngine;
  }

  @Override
  public ResolvableExpression visitCurrentDateAtom(VtlParser.CurrentDateAtomContext ctx) {
    return TimeExecutor.currentDate(ctx);
  }

  @Override
  public ResolvableExpression visitFlowAtom(VtlParser.FlowAtomContext ctx) {
    try {
      if (ctx.FLOW_TO_STOCK() != null) {
        return TimeExecutor.flowToStock(ctx, expressionVisitor, processingEngine);
      }
      if (ctx.STOCK_TO_FLOW() != null) {
        return TimeExecutor.stockToFlow(
            ctx, expressionVisitor, processingEngine, genericFunctionsVisitor);
      }
      throw new UnsupportedOperationException("unknown op token " + ctx.op);
    } catch (VtlScriptException e) {
      throw new VtlRuntimeException(e);
    }
  }

  @Override
  public ResolvableExpression visitTimeShiftAtom(VtlParser.TimeShiftAtomContext ctx) {
    try {
      return TimeExecutor.timeShift(
          ctx, expressionVisitor, processingEngine, genericFunctionsVisitor);
    } catch (VtlScriptException e) {
      throw new VtlRuntimeException(e);
    }
  }

  @Override
  public ResolvableExpression visitPeriodAtom(VtlParser.PeriodAtomContext ctx) {
    try {
      return TimeExecutor.periodIndicator(
          ctx, expressionVisitor, processingEngine, genericFunctionsVisitor);
    } catch (VtlScriptException e) {
      throw new VtlRuntimeException(e);
    }
  }

  @Override
  public ResolvableExpression visitFillTimeAtom(VtlParser.FillTimeAtomContext ctx) {
    try {
      return TimeExecutor.fillTimeSeries(ctx, expressionVisitor);
    } catch (VtlScriptException e) {
      throw new VtlRuntimeException(e);
    }
  }

  @Override
  public ResolvableExpression visitTimeAggAtom(VtlParser.TimeAggAtomContext ctx) {
    try {
      return TimeExecutor.timeAgg(ctx, expressionVisitor, genericFunctionsVisitor);
    } catch (VtlScriptException e) {
      throw new VtlRuntimeException(e);
    }
  }

  @Override
  public ResolvableExpression visitYearAtom(VtlParser.YearAtomContext ctx) {
    return invokeUnary("getyear", ctx.expr(), ctx);
  }

  @Override
  public ResolvableExpression visitMonthAtom(VtlParser.MonthAtomContext ctx) {
    return invokeUnary("getmonth", ctx.expr(), ctx);
  }

  @Override
  public ResolvableExpression visitDayOfMonthAtom(VtlParser.DayOfMonthAtomContext ctx) {
    return invokeUnary("dayofmonth", ctx.expr(), ctx);
  }

  @Override
  public ResolvableExpression visitDayOfYearAtom(VtlParser.DayOfYearAtomContext ctx) {
    return invokeUnary("dayofyear", ctx.expr(), ctx);
  }

  @Override
  public ResolvableExpression visitDateDiffAtom(VtlParser.DateDiffAtomContext ctx) {
    try {
      return genericFunctionsVisitor.invokeFunction(
          "datediff",
          List.of(expressionVisitor.visit(ctx.dateFrom), expressionVisitor.visit(ctx.dateTo)),
          fromContext(ctx));
    } catch (VtlScriptException e) {
      throw new VtlRuntimeException(e);
    }
  }

  @Override
  public ResolvableExpression visitDateAddAtom(VtlParser.DateAddAtomContext ctx) {
    try {
      return genericFunctionsVisitor.invokeFunction(
          "dateadd",
          List.of(
              expressionVisitor.visit(ctx.op),
              expressionVisitor.visit(ctx.shiftNumber),
              expressionVisitor.visit(ctx.periodInd)),
          fromContext(ctx));
    } catch (VtlScriptException e) {
      throw new VtlRuntimeException(e);
    }
  }

  @Override
  public ResolvableExpression visitDayToYearAtom(VtlParser.DayToYearAtomContext ctx) {
    return invokeUnary("daytoyear", ctx.expr(), ctx);
  }

  @Override
  public ResolvableExpression visitDayToMonthAtom(VtlParser.DayToMonthAtomContext ctx) {
    return invokeUnary("daytomonth", ctx.expr(), ctx);
  }

  @Override
  public ResolvableExpression visitYearTodayAtom(VtlParser.YearTodayAtomContext ctx) {
    return invokeUnary("yeartoday", ctx.expr(), ctx);
  }

  @Override
  public ResolvableExpression visitMonthTodayAtom(VtlParser.MonthTodayAtomContext ctx) {
    return invokeUnary("monthtoday", ctx.expr(), ctx);
  }

  private ResolvableExpression invokeUnary(
      String name, VtlParser.ExprContext expr, fr.insee.vtl.antlr.runtime.ParserRuleContext ctx) {
    try {
      return genericFunctionsVisitor.invokeFunction(
          name, List.of(expressionVisitor.visit(expr)), fromContext(ctx));
    } catch (VtlScriptException e) {
      throw new VtlRuntimeException(e);
    }
  }
}
