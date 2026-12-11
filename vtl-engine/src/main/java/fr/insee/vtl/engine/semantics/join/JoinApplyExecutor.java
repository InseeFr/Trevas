package fr.insee.vtl.engine.semantics.join;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;

import fr.insee.vtl.antlr.runtime.tree.ParseTree;
import fr.insee.vtl.engine.VtlScriptEngine;
import fr.insee.vtl.engine.exceptions.InvalidArgumentException;
import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.engine.visitors.expression.ExpressionVisitor;
import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.DatasetExpression;
import fr.insee.vtl.model.ProcessingEngine;
import fr.insee.vtl.model.ResolvableExpression;
import fr.insee.vtl.model.Structured.Component;
import fr.insee.vtl.model.Structured.DataStructure;
import fr.insee.vtl.parser.VtlParser;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Expands join {@code apply expr} into {@link ProcessingEngine#executeCalc} + {@link
 * ProcessingEngine#executeProject}: for each homonym measure {@code M}, evaluate {@code expr} with
 * each referenced alias bound to that alias's {@code M} component.
 */
public final class JoinApplyExecutor {

  private JoinApplyExecutor() {}

  public static DatasetExpression apply(
      DatasetExpression joined,
      VtlParser.JoinApplyClauseContext ctx,
      Map<String, DatasetExpression> operands,
      ProcessingEngine engine,
      VtlScriptEngine scriptEngine) {

    Set<String> aliases = operands.keySet();
    Set<String> referenced = referencedAliases(ctx.expr(), aliases);
    if (referenced.isEmpty()) {
      throw new VtlRuntimeException(
          new InvalidArgumentException(
              "join apply expression must reference at least one join alias", fromContext(ctx)));
    }

    List<String> homonymMeasures = homonymMeasures(operands, referenced);
    if (homonymMeasures.isEmpty()) {
      throw new VtlRuntimeException(
          new InvalidArgumentException(
              "join apply requires at least one measure common to all referenced aliases",
              fromContext(ctx)));
    }

    DataStructure structure = joined.getDataStructure();
    Map<String, ResolvableExpression> calcs = new LinkedHashMap<>();
    Map<String, Dataset.Role> roles = new LinkedHashMap<>();
    Map<String, String> expressionStrings = new LinkedHashMap<>();
    String exprText = ctx.expr().getText();

    for (String measure : homonymMeasures) {
      Map<String, Object> bindings = new HashMap<>();
      structure.values().forEach(component -> bindings.put(component.getName(), component));
      for (String alias : referenced) {
        String physical = resolveAliasedMeasure(structure, alias, measure);
        Component component = structure.get(physical);
        if (component == null || !component.isMeasure()) {
          throw new VtlRuntimeException(
              new InvalidArgumentException(
                  "measure '" + measure + "' not found for alias '" + alias + "'",
                  fromContext(ctx)));
        }
        bindings.put(alias, component);
      }
      ExpressionVisitor visitor = new ExpressionVisitor(bindings, engine, scriptEngine);
      calcs.put(measure, visitor.visit(ctx.expr()));
      roles.put(measure, Dataset.Role.MEASURE);
      expressionStrings.put(measure, exprText);
    }

    DatasetExpression calculated = engine.executeCalc(joined, calcs, roles, expressionStrings);

    Set<String> dropPhysical = new HashSet<>();
    for (String measure : homonymMeasures) {
      for (String alias : referenced) {
        dropPhysical.add(resolveAliasedMeasure(structure, alias, measure));
      }
    }

    List<String> keep = new ArrayList<>();
    for (Component component : calculated.getDataStructure().componentsInOrder()) {
      String name = component.getName();
      if (dropPhysical.contains(name)) {
        continue;
      }
      keep.add(name);
    }
    // Ensure computed measures appear (executeCalc may keep prior same-name columns).
    for (String measure : homonymMeasures) {
      if (!keep.contains(measure)) {
        keep.add(measure);
      }
    }
    return engine.executeProject(calculated, keep);
  }

  private static String resolveAliasedMeasure(
      DataStructure structure, String alias, String measure) {
    String prefixed = alias + "#" + measure;
    if (structure.containsKey(prefixed)) {
      return prefixed;
    }
    if (structure.containsKey(measure)) {
      return measure;
    }
    return prefixed;
  }

  private static List<String> homonymMeasures(
      Map<String, DatasetExpression> operands, Set<String> referenced) {
    List<String> intersection = null;
    for (String alias : referenced) {
      DatasetExpression operand = operands.get(alias);
      Set<String> measures = new LinkedHashSet<>();
      for (Component component : operand.getDataStructure().getMeasures()) {
        measures.add(component.getName());
      }
      if (intersection == null) {
        intersection = new ArrayList<>(measures);
      } else {
        intersection.removeIf(m -> !measures.contains(m));
      }
    }
    return intersection == null ? List.of() : intersection;
  }

  private static Set<String> referencedAliases(ParseTree tree, Set<String> aliases) {
    Set<String> found = new LinkedHashSet<>();
    collectAliases(tree, aliases, found);
    return found;
  }

  private static void collectAliases(ParseTree tree, Set<String> aliases, Set<String> found) {
    if (tree instanceof VtlParser.VarIdExprContext varId) {
      String name = varId.getText();
      if (aliases.contains(name)) {
        found.add(name);
      }
    }
    for (int i = 0; i < tree.getChildCount(); i++) {
      collectAliases(tree.getChild(i), aliases, found);
    }
  }
}
