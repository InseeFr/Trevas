package fr.insee.vtl.engine.semantics.clause;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;

import fr.insee.vtl.engine.exceptions.InvalidArgumentException;
import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.Dataset.Role;
import fr.insee.vtl.model.DatasetExpression;
import fr.insee.vtl.model.Positioned;
import fr.insee.vtl.model.Structured.Component;
import fr.insee.vtl.model.Structured.DataStructure;
import fr.insee.vtl.parser.VtlParser;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Clause dispatch for {@code [ unpivot id, measure ]}. */
public final class UnpivotClauseExecutor {

  private UnpivotClauseExecutor() {}

  public static DatasetExpression execute(
      DatasetExpression dataset, VtlParser.PivotOrUnpivotClauseContext ctx) {
    Positioned pos = fromContext(ctx);
    String idName = ctx.id_.getText();
    String measureName = ctx.mea.getText();
    DataStructure input = dataset.getDataStructure();

    if (input.containsKey(idName)) {
      throw new VtlRuntimeException(
          new InvalidArgumentException(
              "unpivot identifier " + idName + " already exists in the operand",
              fromContext(ctx.id_)));
    }
    if (input.containsKey(measureName)) {
      throw new VtlRuntimeException(
          new InvalidArgumentException(
              "unpivot measure " + measureName + " already exists in the operand",
              fromContext(ctx.mea)));
    }
    List<Component> measures = input.getMeasures();
    if (measures.isEmpty()) {
      throw new VtlRuntimeException(
          new InvalidArgumentException("unpivot requires at least one measure", pos));
    }
    Class<?> measureType = measures.get(0).getType();
    for (Component measure : measures) {
      if (!measureType.equals(measure.getType())) {
        throw new VtlRuntimeException(
            new InvalidArgumentException(
                "unpivot requires all measures on the same type", fromContext(ctx.mea)));
      }
    }

    DataStructure output = previewStructure(input, idName, measureName, measureType);
    return new DatasetExpression(pos) {
      @Override
      public Dataset resolve(Map<String, Object> context) {
        return UnpivotOperator.apply(dataset.resolve(context), idName, measureName);
      }

      @Override
      public DataStructure getDataStructure() {
        return output;
      }
    };
  }

  private static DataStructure previewStructure(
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
