package fr.insee.vtl.engine.semantics.aggregation;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;

import fr.insee.vtl.engine.semantics.DatasetResults;
import fr.insee.vtl.engine.semantics.time.TimeAggExpression;
import fr.insee.vtl.engine.semantics.time.TimeExecutor;
import fr.insee.vtl.engine.visitors.GroupAllVisitor;
import fr.insee.vtl.engine.visitors.GroupByVisitor;
import fr.insee.vtl.engine.visitors.expression.ExpressionVisitor;
import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.DatasetExpression;
import fr.insee.vtl.model.ProcessingEngine;
import fr.insee.vtl.model.ResolvableExpression;
import fr.insee.vtl.model.Structured;
import fr.insee.vtl.parser.VtlParser;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Resolves grouping clauses and applies group-all conversion when needed. */
public final class GroupingResolver {

  private GroupingResolver() {}

  /**
   * @param groupingHost parse tree node that contains an optional {@link
   *     VtlParser.GroupingClauseContext} child (e.g. {@link VtlParser.AggrClauseContext} or {@link
   *     VtlParser.AggrDatasetContext}).
   */
  public static GroupingPlan resolve(
      DatasetExpression dataset,
      VtlParser.GroupingClauseContext groupingClause,
      ExpressionVisitor expressionVisitor,
      ProcessingEngine processingEngine) {
    GroupingPlan.Builder plan = GroupingPlan.builder(dataset);
    List<String> groupBy = new ArrayList<>();

    if (groupingClause != null) {
      ResolvableExpression groupAll = new GroupAllVisitor(expressionVisitor).visit(groupingClause);
      if (groupAll != null) {
        if (!(groupingClause instanceof VtlParser.GroupAllContext groupAllCtx)) {
          throw new IllegalStateException("group all expression without GroupAllContext");
        }
        String targetId = GroupAllTarget.resolve(plan.getDataset().getDataStructure(), groupAllCtx);
        ResolvableExpression conversion =
            bindGroupAllConversion(groupAll, groupAllCtx, targetId, plan);
        DatasetExpression converted =
            processingEngine.executeCalc(
                plan.getDataset(),
                Map.of(targetId, conversion),
                Map.of(targetId, Dataset.Role.IDENTIFIER),
                Map.of());
        plan.withDataset(converted);
        // VTL: convert one identifier in place and keep all identifiers for grouping.
        groupBy.addAll(converted.getIdentifierNames());
      } else {
        groupBy.addAll(
            new GroupByVisitor(plan.getDataset().getDataStructure()).visit(groupingClause));
      }
    }

    DatasetExpression groupedDataset =
        DatasetResults.withStructure(
            plan.getDataset(), groupByStructure(plan.getDataset().getDataStructure(), groupBy));

    return GroupingPlan.builder(groupedDataset).addGroupByKeys(groupBy).build();
  }

  private static ResolvableExpression bindGroupAllConversion(
      ResolvableExpression groupAll,
      VtlParser.GroupAllContext groupAllCtx,
      String targetId,
      GroupingPlan.Builder plan) {
    Structured.Component target = plan.getDataset().getDataStructure().get(targetId);
    String periodTo = null;
    if (groupAll instanceof TimeAggExpression timeAgg) {
      periodTo = timeAgg.periodIndTo();
    } else {
      VtlParser.TimeAggAtomContext timeAggCtx = TimeExecutor.findTimeAggAtom(groupAllCtx.expr());
      if (timeAggCtx != null) {
        periodTo = TimeExecutor.timeAggPeriodTo(timeAggCtx);
      }
    }
    if (periodTo != null) {
      return TimeExecutor.timeAggForComponent(
          periodTo, targetId, target.getType(), fromContext(groupAllCtx));
    }
    return groupAll;
  }

  private static Structured.DataStructure groupByStructure(
      Structured.DataStructure input, List<String> groupBy) {
    List<Structured.Component> components =
        input.componentsInOrder().stream()
            .map(
                component ->
                    groupBy.contains(component.getName())
                        ? new Structured.Component(
                            component.getName(), component.getType(), Dataset.Role.IDENTIFIER)
                        : new Structured.Component(component))
            .toList();
    return new Structured.DataStructure(components);
  }
}
