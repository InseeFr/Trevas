package fr.insee.vtl.engine.semantics.aggregation;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;

import fr.insee.vtl.antlr.runtime.tree.ParseTree;
import fr.insee.vtl.engine.exceptions.InvalidArgumentException;
import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.model.Structured.Component;
import fr.insee.vtl.model.Structured.DataStructure;
import fr.insee.vtl.parser.VtlParser;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.threeten.extra.Interval;
import org.threeten.extra.PeriodDuration;

/**
 * Resolves which identifier {@code group all conversionExpr} converts (VTL: one identifier,
 * converted in place; all identifiers kept for grouping).
 */
final class GroupAllTarget {

  private GroupAllTarget() {}

  static String resolve(DataStructure structure, VtlParser.GroupAllContext ctx) {
    Set<String> identifierNames = identifierNames(structure);
    List<String> referencedIds = referencedIdentifiers(ctx.expr(), identifierNames);

    if (referencedIds.size() == 1) {
      return referencedIds.get(0);
    }
    if (referencedIds.isEmpty() && containsTimeAgg(ctx.expr())) {
      List<String> timeIds = timeTypedIdentifiers(structure);
      if (timeIds.size() == 1) {
        return timeIds.get(0);
      }
      throw new VtlRuntimeException(
          new InvalidArgumentException(
              "group all time_agg requires exactly one time identifier in the dataset",
              fromContext(ctx)));
    }
    if (referencedIds.isEmpty()) {
      throw new VtlRuntimeException(
          new InvalidArgumentException(
              "group all conversionExpr must reference exactly one identifier", fromContext(ctx)));
    }
    throw new VtlRuntimeException(
        new InvalidArgumentException(
            "group all conversionExpr references multiple identifiers: " + referencedIds,
            fromContext(ctx)));
  }

  private static Set<String> identifierNames(DataStructure structure) {
    Set<String> names = new LinkedHashSet<>();
    for (Component component : structure.getIdentifiers()) {
      names.add(component.getName());
    }
    return names;
  }

  private static List<String> referencedIdentifiers(ParseTree tree, Set<String> identifierNames) {
    LinkedHashSet<String> found = new LinkedHashSet<>();
    collectVarIds(tree, identifierNames, found);
    return new ArrayList<>(found);
  }

  private static void collectVarIds(
      ParseTree tree, Set<String> identifierNames, Set<String> found) {
    if (tree instanceof VtlParser.VarIDContext varId) {
      String name = stripQuotes(varId.getText());
      if (identifierNames.contains(name)) {
        found.add(name);
      }
      return;
    }
    for (int i = 0; i < tree.getChildCount(); i++) {
      collectVarIds(tree.getChild(i), identifierNames, found);
    }
  }

  private static boolean containsTimeAgg(ParseTree tree) {
    if (tree instanceof VtlParser.TimeAggAtomContext) {
      return true;
    }
    for (int i = 0; i < tree.getChildCount(); i++) {
      if (containsTimeAgg(tree.getChild(i))) {
        return true;
      }
    }
    return false;
  }

  private static List<String> timeTypedIdentifiers(DataStructure structure) {
    List<String> timeIds = new ArrayList<>();
    for (Component component : structure.getIdentifiers()) {
      if (isTimeType(component.getType())) {
        timeIds.add(component.getName());
      }
    }
    return timeIds;
  }

  private static boolean isTimeType(Class<?> type) {
    return Instant.class.equals(type)
        || LocalDate.class.equals(type)
        || OffsetDateTime.class.equals(type)
        || ZonedDateTime.class.equals(type)
        || Interval.class.equals(type)
        || PeriodDuration.class.equals(type);
  }

  private static String stripQuotes(String text) {
    if (text.startsWith("'") && text.endsWith("'") && text.length() >= 2) {
      return text.substring(1, text.length() - 1);
    }
    return text;
  }
}
