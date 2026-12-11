package fr.insee.vtl.engine.semantics.time;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;

import fr.insee.vtl.antlr.runtime.tree.ParseTree;
import fr.insee.vtl.engine.exceptions.InvalidArgumentException;
import fr.insee.vtl.engine.expressions.ComponentExpression;
import fr.insee.vtl.engine.visitors.expression.ExpressionVisitor;
import fr.insee.vtl.engine.visitors.expression.functions.GenericFunctionsVisitor;
import fr.insee.vtl.model.*;
import fr.insee.vtl.model.exceptions.VtlScriptException;
import fr.insee.vtl.parser.VtlParser;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.threeten.extra.Interval;

/** VTL time operators ({@code current_date}, {@code flow_to_stock}, {@code timeshift}, …). */
public final class TimeExecutor {

  private TimeExecutor() {}

  public static ResolvableExpression currentDate(VtlParser.CurrentDateAtomContext ctx) {
    return new ConstantExpression(Instant.now(), fromContext(ctx));
  }

  public static DatasetExpression flowToStock(
      VtlParser.FlowAtomContext ctx, ExpressionVisitor expressionVisitor, ProcessingEngine engine)
      throws VtlScriptException {
    Positioned position = fromContext(ctx);
    DatasetExpression dataset = requireDataset(expressionVisitor.visit(ctx.expr()), position);
    return flowToStock(engine, dataset, requireTimeColumn(ctx, dataset));
  }

  public static DatasetExpression stockToFlow(
      VtlParser.FlowAtomContext ctx,
      ExpressionVisitor expressionVisitor,
      ProcessingEngine engine,
      GenericFunctionsVisitor genericFunctions)
      throws VtlScriptException {
    Positioned position = fromContext(ctx);
    DatasetExpression dataset = requireDataset(expressionVisitor.visit(ctx.expr()), position);
    return stockToFlow(
        engine, genericFunctions, dataset, requireTimeColumn(ctx, dataset), position);
  }

  public static ResolvableExpression timeShift(
      VtlParser.TimeShiftAtomContext ctx,
      ExpressionVisitor expressionVisitor,
      ProcessingEngine engine,
      GenericFunctionsVisitor genericFunctions)
      throws VtlScriptException {
    ResolvableExpression operand = expressionVisitor.visit(ctx.expr());
    long offset = Long.parseLong(ctx.signedInteger().getText());
    Positioned position = fromContext(ctx);
    if (!(operand instanceof DatasetExpression ds)) {
      return genericFunctions.invokeFunction(
          "timeshift", List.of(operand, new ConstantExpression(offset, position)), position);
    }
    return timeShift(engine, genericFunctions, ds, requireTimeColumn(ctx, ds), offset, position);
  }

  public static DatasetExpression stockToFlow(
      ProcessingEngine engine,
      GenericFunctionsVisitor genericFunctions,
      DatasetExpression dataset,
      Structured.Component timeColumn,
      Positioned position) {
    return new DatasetExpression(position) {
      @Override
      public Dataset resolve(Map<String, Object> context) {
        return TimeFlowStock.stockToFlow(dataset.resolve(context), timeColumn);
      }

      @Override
      public DataStructure getDataStructure() {
        return dataset.getDataStructure();
      }
    };
  }

  public static DatasetExpression flowToStock(
      ProcessingEngine engine, DatasetExpression dataset, Structured.Component timeColumn) {
    return new DatasetExpression(dataset) {
      @Override
      public Dataset resolve(Map<String, Object> context) {
        return TimeFlowStock.flowToStock(dataset.resolve(context), timeColumn);
      }

      @Override
      public DataStructure getDataStructure() {
        return dataset.getDataStructure();
      }
    };
  }

  public static DatasetExpression timeShift(
      ProcessingEngine engine,
      GenericFunctionsVisitor genericFunctions,
      DatasetExpression dataset,
      Structured.Component timeColumn,
      long offset,
      Positioned position) {
    return new DatasetExpression(position) {
      @Override
      public Dataset resolve(Map<String, Object> context) {
        return TimeShifter.shift(dataset.resolve(context), timeColumn, offset);
      }

      @Override
      public DataStructure getDataStructure() {
        return dataset.getDataStructure();
      }
    };
  }

  public static ResolvableExpression periodIndicator(
      VtlParser.PeriodAtomContext ctx,
      ExpressionVisitor expressionVisitor,
      ProcessingEngine engine,
      GenericFunctionsVisitor genericFunctions)
      throws VtlScriptException {
    if (ctx.expr() == null) {
      throw new InvalidArgumentException("period_indicator requires an operand", fromContext(ctx));
    }
    Positioned position = fromContext(ctx);
    ResolvableExpression operand = expressionVisitor.visit(ctx.expr());
    if (operand instanceof DatasetExpression ds) {
      return periodIndicatorDataset(engine, genericFunctions, ds, position);
    }
    return genericFunctions.invokeFunction("period_indicator", List.of(operand), position);
  }

  public static DatasetExpression periodIndicatorDataset(
      ProcessingEngine engine,
      GenericFunctionsVisitor genericFunctions,
      DatasetExpression dataset,
      Positioned position)
      throws VtlScriptException {
    Structured.Component timeColumn = requireTimeColumn(dataset, position);
    ResolvableExpression indicator =
        genericFunctions.invokeFunction(
            "period_indicator", List.of(new ComponentExpression(timeColumn, position)), position);
    DatasetExpression withIndicator =
        engine.executeCalc(
            dataset,
            Map.of("duration_var", indicator),
            Map.of("duration_var", Dataset.Role.MEASURE),
            Map.of());
    List<String> keep =
        Stream.concat(
                dataset.getIdentifiers().stream().map(Structured.Component::getName),
                Stream.of("duration_var"))
            .collect(Collectors.toList());
    return engine.executeProject(withIndicator, keep);
  }

  public static DatasetExpression fillTimeSeries(
      VtlParser.FillTimeAtomContext ctx, ExpressionVisitor expressionVisitor)
      throws VtlScriptException {
    Positioned position = fromContext(ctx);
    DatasetExpression dataset = requireDataset(expressionVisitor.visit(ctx.expr()), position);
    TimeSeriesFiller.Mode mode =
        ctx.ALL() != null ? TimeSeriesFiller.Mode.ALL : TimeSeriesFiller.Mode.SINGLE;
    Structured.Component timeColumn = requireTimeColumn(dataset, position);
    return new DatasetExpression(position) {
      @Override
      public Dataset resolve(Map<String, Object> context) {
        Dataset resolved = dataset.resolve(context);
        return TimeSeriesFiller.fill(resolved, timeColumn, mode);
      }

      @Override
      public DataStructure getDataStructure() {
        return dataset.getDataStructure();
      }
    };
  }

  public static ResolvableExpression timeAgg(
      VtlParser.TimeAggAtomContext ctx,
      ExpressionVisitor expressionVisitor,
      GenericFunctionsVisitor genericFunctions)
      throws VtlScriptException {
    Positioned position = fromContext(ctx);
    String periodTo = stripQuotes(ctx.periodIndTo.getText());
    if (ctx.op == null || ctx.op.expr() == null) {
      // Unbound form for `group all time_agg("A")` - GroupingResolver binds the time id.
      return new TimeAggExpression(periodTo, position);
    }
    ResolvableExpression operand = expressionVisitor.visit(ctx.op.expr());
    return genericFunctions.invokeFunction(
        "time_agg", List.of(operand, new ConstantExpression(periodTo, position)), position);
  }

  public static ResolvableExpression timeAggForComponent(
      String periodIndTo, String targetId, Class<?> type, Positioned position) {
    return ResolvableExpression.withType(Interval.class)
        .withPosition(position)
        .using(
            context -> {
              Object raw = context.get(targetId);
              Interval period = coerceInterval(raw, type);
              return fr.insee.vtl.engine.functions.providers.TemporalFunctionsProvider.time_agg(
                  period, periodIndTo);
            });
  }

  public static String timeAggPeriodTo(VtlParser.TimeAggAtomContext ctx) {
    return stripQuotes(ctx.periodIndTo.getText());
  }

  public static VtlParser.TimeAggAtomContext findTimeAggAtom(ParseTree tree) {
    if (tree == null) {
      return null;
    }
    if (tree instanceof VtlParser.TimeAggAtomContext timeAgg) {
      return timeAgg;
    }
    if (tree instanceof VtlParser.TimeFunctionsContext tfc) {
      return findTimeAggAtom(tfc.timeOperators());
    }
    for (int i = 0; i < tree.getChildCount(); i++) {
      VtlParser.TimeAggAtomContext found = findTimeAggAtom(tree.getChild(i));
      if (found != null) {
        return found;
      }
    }
    return null;
  }

  private static Interval coerceInterval(Object raw, Class<?> declaredType) {
    if (raw instanceof Interval interval) {
      return interval;
    }
    if (raw instanceof String s) {
      return fr.insee.vtl.model.time.SdmxTimePeriods.parse(s);
    }
    if (raw instanceof Instant instant) {
      return fr.insee.vtl.model.time.SdmxTimePeriods.aggregateTo(
          Interval.of(instant, instant.plusSeconds(1)), "A");
    }
    throw new ClassCastException("cannot use " + raw + " (" + declaredType + ") as time period");
  }

  private static String stripQuotes(String text) {
    if (text != null && text.length() >= 2 && text.startsWith("\"") && text.endsWith("\"")) {
      return text.substring(1, text.length() - 1);
    }
    return text;
  }

  private static DatasetExpression requireDataset(ResolvableExpression operand, Positioned position)
      throws InvalidArgumentException {
    if (operand instanceof DatasetExpression ds) {
      return ds;
    }
    throw new InvalidArgumentException(
        "time operators on datasets only support datasets", position);
  }

  private static Structured.Component requireTimeColumn(ParseTree ctx, DatasetExpression ds)
      throws InvalidArgumentException {
    return requireTimeColumn(ds, fromContext(ctx));
  }

  private static Structured.Component requireTimeColumn(DatasetExpression ds, Positioned position)
      throws InvalidArgumentException {
    return ds.getIdentifiers().stream()
        .filter(TimeExecutor::isTimeColumn)
        .findFirst()
        .orElseThrow(() -> new InvalidArgumentException("no time column in dataset", position));
  }

  private static boolean isTimeColumn(Structured.Component component) {
    Class<?> type = component.getType();
    return type.equals(Interval.class)
        || type.equals(Instant.class)
        || type.equals(ZonedDateTime.class)
        || type.equals(OffsetDateTime.class);
  }
}
