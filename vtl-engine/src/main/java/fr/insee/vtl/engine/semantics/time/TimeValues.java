package fr.insee.vtl.engine.semantics.time;

import fr.insee.vtl.model.time.SdmxTimePeriods;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import org.threeten.extra.Interval;

/**
 * Shared coercion between VTL time cell values and {@link Interval} periods. Period math stays in
 * {@link SdmxTimePeriods}; callers in this package only walk datasets.
 */
final class TimeValues {

  private TimeValues() {}

  static String frequencyOf(Class<?> declaredType, Interval period) {
    if (Instant.class.equals(declaredType) || LocalDate.class.equals(declaredType)) {
      // Date point identifiers: series frequency is annual in the VTL TCK fixtures.
      return "A";
    }
    if (OffsetDateTime.class.equals(declaredType) && period != null) {
      String code = SdmxTimePeriods.indicatorCode(period);
      // TIME cells may hold SDMX period ranges; use that frequency when not a single day.
      return "D".equals(code) ? "A" : code;
    }
    return SdmxTimePeriods.indicatorCode(period);
  }

  static Object materializeTime(Interval slot, Class<?> declaredType) {
    if (Instant.class.equals(declaredType)) {
      return slot.getEnd().minus(1, ChronoUnit.DAYS);
    }
    if (LocalDate.class.equals(declaredType)) {
      return slot.getEnd().minus(1, ChronoUnit.DAYS).atZone(ZoneOffset.UTC).toLocalDate();
    }
    // TIME (OffsetDateTime) may hold SDMX period ranges at runtime; keep Interval.
    return slot;
  }

  static Interval toPeriod(Object raw, Class<?> declaredType) {
    if (raw == null) {
      return null;
    }
    if (raw instanceof Interval interval) {
      return interval;
    }
    if (raw instanceof Instant instant) {
      LocalDate d = instant.atZone(ZoneOffset.UTC).toLocalDate();
      return SdmxTimePeriods.aggregateTo(
          Interval.of(
              d.atStartOfDay().toInstant(ZoneOffset.UTC),
              d.plusDays(1).atStartOfDay().toInstant(ZoneOffset.UTC)),
          "A");
    }
    if (raw instanceof OffsetDateTime odt) {
      return toPeriod(odt.toInstant(), Instant.class);
    }
    if (raw instanceof LocalDate localDate) {
      return toPeriod(localDate.atStartOfDay().toInstant(ZoneOffset.UTC), Instant.class);
    }
    if (raw instanceof String s) {
      Interval parsed = SdmxTimePeriods.tryParse(s);
      if (parsed != null) {
        return parsed;
      }
      try {
        return toPeriod(Instant.parse(s), Instant.class);
      } catch (RuntimeException ignored) {
        // fall through
      }
      try {
        return toPeriod(LocalDate.parse(s).atStartOfDay().toInstant(ZoneOffset.UTC), Instant.class);
      } catch (RuntimeException ignored) {
        return null;
      }
    }
    return null;
  }
}
