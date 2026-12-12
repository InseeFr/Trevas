package fr.insee.vtl.engine.semantics.clause;

import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.Dataset.Role;
import fr.insee.vtl.model.InMemoryDataset;
import fr.insee.vtl.model.Structured.Component;
import fr.insee.vtl.model.Structured.DataPoint;
import fr.insee.vtl.model.Structured.DataStructure;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * VTL {@code unpivot}: each non-null measure of an input Data Point becomes a result row with a new
 * identifier (measure name) and a new measure (measure value).
 */
public final class UnpivotOperator {

  private UnpivotOperator() {}

  public static Dataset apply(Dataset dataset, String idName, String measureName) {
    DataStructure input = dataset.getDataStructure();
    List<Component> measures = input.getMeasures();
    if (measures.isEmpty()) {
      throw new IllegalArgumentException("unpivot requires at least one measure");
    }
    Class<?> measureType = measures.get(0).getType();
    for (Component measure : measures) {
      if (!measureType.equals(measure.getType())) {
        throw new IllegalArgumentException(
            "unpivot requires all measures on the same value domain / type");
      }
    }
    if (input.containsKey(idName)) {
      throw new IllegalArgumentException(
          "unpivot identifier " + idName + " already exists in the operand");
    }
    if (input.containsKey(measureName)) {
      throw new IllegalArgumentException(
          "unpivot measure " + measureName + " already exists in the operand");
    }

    DataStructure output = buildOutputStructure(input, idName, measureName, measureType);
    List<DataPoint> rows = new ArrayList<>();
    List<String> keptNames =
        output.keySet().stream().filter(n -> !n.equals(idName) && !n.equals(measureName)).toList();

    for (DataPoint dp : dataset.getDataPoints()) {
      for (Component measure : measures) {
        Object value = dp.get(measure.getName());
        if (value == null) {
          continue;
        }
        Map<String, Object> values = new LinkedHashMap<>();
        for (String kept : keptNames) {
          values.put(kept, dp.get(kept));
        }
        values.put(idName, measure.getName());
        values.put(measureName, value);
        rows.add(new DataPoint(output, values));
      }
    }
    return InMemoryDataset.ofDataPoints(rows, output);
  }

  private static DataStructure buildOutputStructure(
      DataStructure input, String idName, String measureName, Class<?> measureType) {
    Map<String, Component> components = new LinkedHashMap<>();
    for (Component component : input.values()) {
      if (component.isMeasure()) {
        continue;
      }
      components.put(component.getName(), component);
    }
    components.put(idName, new Component(idName, String.class, Role.IDENTIFIER));
    components.put(measureName, new Component(measureName, measureType, Role.MEASURE));
    return new DataStructure(components.values());
  }
}
