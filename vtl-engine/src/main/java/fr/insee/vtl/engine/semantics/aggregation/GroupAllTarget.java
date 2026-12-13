package fr.insee.vtl.engine.semantics.aggregation;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;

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
import java.util.List;
import org.threeten.extra.Interval;
import org.threeten.extra.PeriodDuration;

/**
 * Resolves which identifier {@code group all time_agg("…")} converts (VTL: one time identifier,
 * converted in place; all identifiers kept for grouping).
 */
final class GroupAllTarget {

  private GroupAllTarget() {}

  static String resolve(DataStructure structure, VtlParser.GroupAllContext ctx) {
    if (ctx.TIME_AGG() != null) {
      List<String> timeIds = timeTypedIdentifiers(structure);
      if (timeIds.size() == 1) {
        return timeIds.get(0);
      }
      throw new VtlRuntimeException(
          new InvalidArgumentException(
              "group all time_agg requires exactly one time identifier in the dataset",
              fromContext(ctx)));
    }
    throw new VtlRuntimeException(
        new InvalidArgumentException(
            "group all without time_agg does not convert an identifier", fromContext(ctx)));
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
}
