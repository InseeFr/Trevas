package fr.insee.vtl.engine.semantics.set;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;

import fr.insee.vtl.antlr.runtime.RuleContext;
import fr.insee.vtl.engine.exceptions.InvalidArgumentException;
import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.model.DatasetExpression;
import fr.insee.vtl.model.Structured;
import fr.insee.vtl.parser.VtlParser;
import java.util.List;
import java.util.stream.Collectors;

/** Shared structure checks for VTL set operators. */
final class SetStructureSupport {

  private SetStructureSupport() {}

  static void assertCompatible(
      List<DatasetExpression> datasets,
      List<? extends VtlParser.ExprContext> exprs,
      RuleContext ctx) {
    Structured.DataStructure structure = null;
    for (int i = 0; i < datasets.size(); i++) {
      DatasetExpression dataset = datasets.get(i);
      if (structure == null) {
        structure = dataset.getDataStructure();
      } else if (!structure.equals(dataset.getDataStructure())) {
        VtlParser.ExprContext expr = exprs.get(i);
        throw new VtlRuntimeException(
            new InvalidArgumentException(
                "dataset structure of %s is incompatible with %s"
                    .formatted(
                        expr.getText(),
                        exprs.stream().map(RuleContext::getText).collect(Collectors.joining(", "))),
                fromContext(ctx)));
      }
    }
  }

  static List<String> identifierNames(DatasetExpression dataset) {
    return dataset.getIdentifiers().stream().map(Structured.Component::getName).toList();
  }
}
