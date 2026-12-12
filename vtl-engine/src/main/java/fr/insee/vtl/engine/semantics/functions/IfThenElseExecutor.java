package fr.insee.vtl.engine.semantics.functions;

import fr.insee.vtl.engine.exceptions.InvalidArgumentException;
import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.engine.expressions.ComponentExpression;
import fr.insee.vtl.engine.semantics.join.JoinExecutor;
import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.DatasetExpression;
import fr.insee.vtl.model.Positioned;
import fr.insee.vtl.model.ProcessingEngine;
import fr.insee.vtl.model.ResolvableExpression;
import fr.insee.vtl.model.Structured;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Dataset-level {@code if-then-else} per VTL 2.1 Reference Manual.
 *
 * <p>True Data Points of {@code condition} are inner-joined with {@code thenOperand}; false Data
 * Points are inner-joined with {@code elseOperand}; the two partial results are united. A scalar
 * branch feeds every Measure of the result Data Point (structure taken from the dataset branch).
 */
public final class IfThenElseExecutor {

  private IfThenElseExecutor() {}

  public static boolean isDatasetLevel(
      ResolvableExpression condition,
      ResolvableExpression thenOperand,
      ResolvableExpression elseOperand) {
    if (!(condition instanceof DatasetExpression)) {
      return false;
    }
    return thenOperand instanceof DatasetExpression || elseOperand instanceof DatasetExpression;
  }

  public static DatasetExpression execute(
      ProcessingEngine engine,
      DatasetExpression condition,
      ResolvableExpression thenOperand,
      ResolvableExpression elseOperand,
      Positioned position) {
    if (Boolean.FALSE.equals(condition.isMonoMeasure())
        || condition.getMeasures().isEmpty()
        || !Boolean.class.equals(condition.getMeasures().get(0).getType())) {
      throw new VtlRuntimeException(
          new InvalidArgumentException(
              "if-then-else condition dataset must have a unique boolean Measure", position));
    }
    DatasetExpression structureTemplate = structureTemplate(thenOperand, elseOperand, position);
    assertCompatibleDatasetBranches(thenOperand, elseOperand, position);
    boolean bothDatasetBranches =
        thenOperand instanceof DatasetExpression && elseOperand instanceof DatasetExpression;
    List<String> resultColumns =
        bothDatasetBranches
            ? structureTemplate.getColumnNames()
            : identifierAndMeasureNames(structureTemplate);

    Structured.Component boolMeasure = condition.getMeasures().get(0);
    List<String> identifierNames =
        condition.getIdentifiers().stream().map(Structured.Component::getName).toList();

    DatasetExpression trueIds =
        projectIdentifiers(
            engine,
            filterByBoolean(engine, condition, boolMeasure, true, position),
            identifierNames);
    DatasetExpression falseIds =
        projectIdentifiers(
            engine,
            filterByBoolean(engine, condition, boolMeasure, false, position),
            identifierNames);

    DatasetExpression thenPart =
        materializeBranch(engine, trueIds, thenOperand, structureTemplate, resultColumns, position);
    DatasetExpression elsePart =
        materializeBranch(
            engine, falseIds, elseOperand, structureTemplate, resultColumns, position);

    return engine.executeUnion(List.of(thenPart, elsePart), identifierNames);
  }

  private static List<String> identifierAndMeasureNames(DatasetExpression dataset) {
    List<String> names = new ArrayList<>();
    dataset.getIdentifiers().forEach(c -> names.add(c.getName()));
    dataset.getMeasures().forEach(c -> names.add(c.getName()));
    return names;
  }

  private static DatasetExpression structureTemplate(
      ResolvableExpression thenOperand, ResolvableExpression elseOperand, Positioned position) {
    if (thenOperand instanceof DatasetExpression thenDs) {
      return thenDs;
    }
    if (elseOperand instanceof DatasetExpression elseDs) {
      return elseDs;
    }
    throw new VtlRuntimeException(
        new InvalidArgumentException(
            "if-then-else at Data Set level requires at least one dataset branch", position));
  }

  private static void assertCompatibleDatasetBranches(
      ResolvableExpression thenOperand, ResolvableExpression elseOperand, Positioned position) {
    if (thenOperand instanceof DatasetExpression thenDs
        && elseOperand instanceof DatasetExpression elseDs
        && !thenDs.getDataStructure().equals(elseDs.getDataStructure())) {
      throw new VtlRuntimeException(
          new InvalidArgumentException(
              "thenOperand and elseOperand datasets must have the same Components in the same roles",
              position));
    }
  }

  private static DatasetExpression filterByBoolean(
      ProcessingEngine engine,
      DatasetExpression condition,
      Structured.Component boolMeasure,
      boolean expected,
      Positioned position) {
    ComponentExpression measureRef = new ComponentExpression(boolMeasure, condition);
    ResolvableExpression predicate =
        ResolvableExpression.withType(Boolean.class)
            .withPosition(position)
            .using(
                c -> {
                  Object value = measureRef.resolve(c);
                  return expected ? Boolean.TRUE.equals(value) : Boolean.FALSE.equals(value);
                });
    String filterText = boolMeasure.getName() + " = " + expected;
    return engine.executeFilter(condition, predicate, filterText);
  }

  private static DatasetExpression projectIdentifiers(
      ProcessingEngine engine, DatasetExpression filtered, List<String> identifierNames) {
    if (identifierNames.isEmpty()) {
      return filtered;
    }
    return engine.executeProject(filtered, identifierNames);
  }

  private static DatasetExpression materializeBranch(
      ProcessingEngine engine,
      DatasetExpression condIds,
      ResolvableExpression operand,
      DatasetExpression structureTemplate,
      List<String> resultColumns,
      Positioned position) {
    if (operand instanceof DatasetExpression branch) {
      Map<String, DatasetExpression> datasets = new LinkedHashMap<>();
      datasets.put("cond", condIds);
      datasets.put("branch", branch);
      DatasetExpression joined = JoinExecutor.innerJoinInferringKeys(engine, datasets);
      return engine.executeProject(joined, resultColumns);
    }
    return fillScalarMeasures(engine, condIds, operand, structureTemplate, resultColumns, position);
  }

  private static DatasetExpression fillScalarMeasures(
      ProcessingEngine engine,
      DatasetExpression condIds,
      ResolvableExpression scalar,
      DatasetExpression structureTemplate,
      List<String> resultColumns,
      Positioned position) {
    Object scalarValue = scalar.resolve(Map.of());
    Map<String, ResolvableExpression> calcs = new LinkedHashMap<>();
    Map<String, Dataset.Role> roles = new LinkedHashMap<>();
    for (Structured.Component measure : structureTemplate.getMeasures()) {
      Class<?> measureType = measure.getType();
      calcs.put(
          measure.getName(),
          ResolvableExpression.withType(Object.class)
              .withPosition(position)
              .using(c -> scalarValue == null ? null : measureType.cast(scalarValue)));
      roles.put(measure.getName(), Dataset.Role.MEASURE);
    }
    DatasetExpression withMeasures = engine.executeCalc(condIds, calcs, roles, Map.of());
    return engine.executeProject(withMeasures, resultColumns);
  }
}
