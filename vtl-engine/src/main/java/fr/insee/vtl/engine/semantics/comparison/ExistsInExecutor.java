package fr.insee.vtl.engine.semantics.comparison;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;

import fr.insee.vtl.engine.exceptions.InvalidArgumentException;
import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.model.DatasetExpression;
import fr.insee.vtl.model.ProcessingEngine;
import fr.insee.vtl.model.Structured;
import fr.insee.vtl.parser.VtlParser;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/** VTL {@code exists_in} orchestration. */
public final class ExistsInExecutor {

  private ExistsInExecutor() {}

  public static DatasetExpression existsIn(
      ProcessingEngine engine,
      DatasetExpression left,
      DatasetExpression right,
      VtlParser.ExistInAtomContext ctx) {
    List<String> leftIds =
        left.getIdentifiers().stream().map(Structured.Component::getName).toList();
    List<String> rightIds =
        right.getIdentifiers().stream().map(Structured.Component::getName).toList();
    Set<String> leftSet = new HashSet<>(leftIds);
    Set<String> rightSet = new HashSet<>(rightIds);
    if (!leftSet.containsAll(rightSet) && !rightSet.containsAll(leftSet)) {
      throw new VtlRuntimeException(
          new InvalidArgumentException(
              "exists_in requires one identifier set to contain the other", fromContext(ctx)));
    }
    List<String> commonIds = leftIds.stream().filter(rightSet::contains).toList();
    return engine.executeExistsIn(left, right, commonIds, retain(ctx));
  }

  private static String retain(VtlParser.ExistInAtomContext ctx) {
    if (ctx.retainType() == null) {
      return "all";
    }
    if (ctx.retainType().ALL() != null) {
      return "all";
    }
    return ctx.retainType().BOOLEAN_CONSTANT().getText().toLowerCase(Locale.ROOT);
  }
}
