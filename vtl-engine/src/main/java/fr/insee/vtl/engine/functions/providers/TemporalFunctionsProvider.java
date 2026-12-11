package fr.insee.vtl.engine.functions.providers;

import com.github.hervian.reflection.Fun;
import fr.insee.vtl.model.time.SdmxTimePeriods;
import java.lang.reflect.Method;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.Period;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.threeten.extra.Interval;
import org.threeten.extra.PeriodDuration;

/** Native temporal scalar operators. */
public final class TemporalFunctionsProvider {

  private static final ZoneId UTC = ZoneOffset.UTC;

  public static Instant addition(Instant op, PeriodDuration dur) {
    return op.plus(dur);
  }

  public static Instant addition(PeriodDuration dur, Instant op) {
    return op.plus(dur);
  }

  public static ZonedDateTime addition(ZonedDateTime op, PeriodDuration dur) {
    return op.plus(dur);
  }

  public static ZonedDateTime addition(PeriodDuration dur, ZonedDateTime op) {
    return op.plus(dur);
  }

  public static OffsetDateTime addition(OffsetDateTime op, PeriodDuration dur) {
    return op.plus(dur);
  }

  public static OffsetDateTime addition(PeriodDuration dur, OffsetDateTime op) {
    return op.plus(dur);
  }

  public static Instant subtraction(Instant op, PeriodDuration amount) {
    return op.minus(amount);
  }

  public static ZonedDateTime subtraction(ZonedDateTime op, PeriodDuration amount) {
    return op.minus(amount);
  }

  public static OffsetDateTime subtraction(OffsetDateTime op, PeriodDuration amount) {
    return op.minus(amount);
  }

  public static Instant subtraction(PeriodDuration amount, Instant op) {
    return op.minus(amount);
  }

  public static ZonedDateTime subtraction(PeriodDuration amount, ZonedDateTime op) {
    return op.minus(amount);
  }

  public static OffsetDateTime subtraction(PeriodDuration amount, OffsetDateTime op) {
    return op.minus(amount);
  }

  public static PeriodDuration subtraction(Instant a, Instant b) {
    return PeriodDuration.between(b, a);
  }

  public static PeriodDuration subtraction(Instant a, OffsetDateTime b) {
    return PeriodDuration.between(b, a);
  }

  public static PeriodDuration subtraction(Instant a, ZonedDateTime b) {
    return PeriodDuration.between(b, a);
  }

  public static PeriodDuration subtraction(OffsetDateTime a, Instant b) {
    return PeriodDuration.between(b, a);
  }

  public static PeriodDuration subtraction(OffsetDateTime a, OffsetDateTime b) {
    return PeriodDuration.between(b, a);
  }

  public static PeriodDuration subtraction(OffsetDateTime a, ZonedDateTime b) {
    return PeriodDuration.between(b, a);
  }

  public static PeriodDuration subtraction(ZonedDateTime a, Instant b) {
    return PeriodDuration.between(b, a);
  }

  public static PeriodDuration subtraction(ZonedDateTime a, OffsetDateTime b) {
    return PeriodDuration.between(b, a);
  }

  public static PeriodDuration subtraction(ZonedDateTime a, ZonedDateTime b) {
    return PeriodDuration.between(b, a);
  }

  public static PeriodDuration multiplication(PeriodDuration a, Long b) {
    return a.multipliedBy(Math.toIntExact(b));
  }

  public static PeriodDuration multiplication(Long b, PeriodDuration a) {
    return multiplication(a, b);
  }

  public static PeriodDuration period_indicator(Interval timePeriod) {
    return SdmxTimePeriods.periodIndicator(timePeriod);
  }

  /** Rolls a time period up to another frequency ({@code time_agg("A")}). */
  public static Interval time_agg(Interval period, String periodIndTo) {
    if (period == null || periodIndTo == null) {
      return null;
    }
    return SdmxTimePeriods.aggregateTo(period, periodIndTo);
  }

  // --- Extract time period (VTL getyear / getmonth / dayofmonth / dayofyear) ---

  public static Long getyear(Instant op) {
    return op == null ? null : (long) op.atZone(UTC).getYear();
  }

  public static Long getyear(OffsetDateTime op) {
    return op == null ? null : (long) op.getYear();
  }

  public static Long getyear(ZonedDateTime op) {
    return op == null ? null : (long) op.getYear();
  }

  public static Long getyear(Interval op) {
    return op == null ? null : getyear(op.getStart());
  }

  public static Long getmonth(Instant op) {
    return op == null ? null : (long) op.atZone(UTC).getMonthValue();
  }

  public static Long getmonth(OffsetDateTime op) {
    return op == null ? null : (long) op.getMonthValue();
  }

  public static Long getmonth(ZonedDateTime op) {
    return op == null ? null : (long) op.getMonthValue();
  }

  public static Long getmonth(Interval op) {
    return op == null ? null : getmonth(op.getStart());
  }

  public static Long dayofmonth(Instant op) {
    return op == null ? null : (long) op.atZone(UTC).getDayOfMonth();
  }

  public static Long dayofmonth(OffsetDateTime op) {
    return op == null ? null : (long) op.getDayOfMonth();
  }

  public static Long dayofmonth(ZonedDateTime op) {
    return op == null ? null : (long) op.getDayOfMonth();
  }

  public static Long dayofmonth(Interval op) {
    return op == null ? null : dayofmonth(op.getStart());
  }

  public static Long dayofyear(Instant op) {
    return op == null ? null : (long) op.atZone(UTC).getDayOfYear();
  }

  public static Long dayofyear(OffsetDateTime op) {
    return op == null ? null : (long) op.getDayOfYear();
  }

  public static Long dayofyear(ZonedDateTime op) {
    return op == null ? null : (long) op.getDayOfYear();
  }

  public static Long dayofyear(Interval op) {
    return op == null ? null : dayofyear(op.getStart());
  }

  // --- datediff: days between dates / time periods (last day of period) ---

  public static Long datediff(Instant from, Instant to) {
    if (from == null || to == null) {
      return null;
    }
    return ChronoUnit.DAYS.between(toLocalDate(from), toLocalDate(to));
  }

  public static Long datediff(Instant from, Interval to) {
    if (from == null || to == null) {
      return null;
    }
    // days from date to last day of period (VTL / TCK)
    return ChronoUnit.DAYS.between(toLocalDate(from), toLocalDate(lastDayOfPeriod(to)));
  }

  public static Long datediff(Interval from, Instant to) {
    if (from == null || to == null) {
      return null;
    }
    return ChronoUnit.DAYS.between(toLocalDate(lastDayOfPeriod(from)), toLocalDate(to));
  }

  public static Long datediff(Interval from, Interval to) {
    return datediff(lastDayOfPeriod(from), lastDayOfPeriod(to));
  }

  public static Long datediff(OffsetDateTime from, OffsetDateTime to) {
    if (from == null || to == null) {
      return null;
    }
    return ChronoUnit.DAYS.between(from.toLocalDate(), to.toLocalDate());
  }

  public static Long datediff(ZonedDateTime from, ZonedDateTime to) {
    if (from == null || to == null) {
      return null;
    }
    return ChronoUnit.DAYS.between(from.toLocalDate(), to.toLocalDate());
  }

  // --- dateadd: shift by period indicator code (D/W/M/Q/S/A/Y) ---

  public static Instant dateadd(Instant op, Long shift, String periodInd) {
    if (op == null || shift == null || periodInd == null) {
      return null;
    }
    return toInstant(shiftLocalDate(toLocalDate(op), shift, periodInd));
  }

  public static OffsetDateTime dateadd(OffsetDateTime op, Long shift, String periodInd) {
    if (op == null || shift == null || periodInd == null) {
      return null;
    }
    LocalDate shifted = shiftLocalDate(op.toLocalDate(), shift, periodInd);
    return shifted.atTime(op.toLocalTime()).atOffset(op.getOffset());
  }

  public static ZonedDateTime dateadd(ZonedDateTime op, Long shift, String periodInd) {
    if (op == null || shift == null || periodInd == null) {
      return null;
    }
    LocalDate shifted = shiftLocalDate(op.toLocalDate(), shift, periodInd);
    return shifted.atTime(op.toLocalTime()).atZone(op.getZone());
  }

  public static Instant dateadd(Interval op, Long shift, String periodInd) {
    return dateadd(lastDayOfPeriod(op), shift, periodInd);
  }

  // --- Duration ↔ days (ISO 8601: Y=365D, M=30D) ---

  public static PeriodDuration daytoyear(Long days) {
    if (days == null) {
      return null;
    }
    long years = days / 365L;
    long rem = days % 365L;
    return PeriodDuration.of(Period.of(toInt(years), 0, toInt(rem)));
  }

  public static PeriodDuration daytomonth(Long days) {
    if (days == null) {
      return null;
    }
    long months = days / 30L;
    long rem = days % 30L;
    return PeriodDuration.of(Period.of(0, toInt(months), toInt(rem)));
  }

  public static Long yeartoday(PeriodDuration duration) {
    if (duration == null) {
      return null;
    }
    Period period = duration.getPeriod();
    return period.getYears() * 365L
        + period.getMonths() * 30L
        + period.getDays()
        + duration.getDuration().toDays();
  }

  public static Long monthtoday(PeriodDuration duration) {
    if (duration == null) {
      return null;
    }
    Period period = duration.getPeriod();
    return period.getYears() * 12L * 30L
        + period.getMonths() * 30L
        + period.getDays()
        + duration.getDuration().toDays();
  }

  private static LocalDate shiftLocalDate(LocalDate date, long shift, String periodInd) {
    String code = periodInd.trim().toUpperCase(Locale.ROOT);
    // Strip quotes if a literal leaked through.
    if (code.length() >= 2 && code.startsWith("\"") && code.endsWith("\"")) {
      code = code.substring(1, code.length() - 1);
    }
    return switch (code) {
      case "D" -> date.plusDays(shift);
      case "W" -> date.plusWeeks(shift);
      case "M" -> date.plusMonths(shift);
      case "Q" -> date.plusMonths(shift * 3);
      case "S" -> date.plusMonths(shift * 6);
      case "A", "Y" -> date.plusYears(shift);
      default ->
          throw new IllegalArgumentException(
              "unsupported period indicator '" + periodInd + "' (expected D, W, M, Q, S, A or Y)");
    };
  }

  private static LocalDate toLocalDate(Instant instant) {
    return instant.atZone(UTC).toLocalDate();
  }

  private static Instant toInstant(LocalDate date) {
    return date.atStartOfDay(UTC).toInstant();
  }

  /** Last inclusive calendar day of a time period (Interval end treated as exclusive). */
  private static Instant lastDayOfPeriod(Interval period) {
    if (period == null) {
      return null;
    }
    return period.getEnd().minus(1, ChronoUnit.DAYS);
  }

  private static int toInt(long value) {
    return Math.toIntExact(value);
  }

  public static Interval timeshift(Interval time, Long n) {
    if (time == null || n == null) {
      return null;
    }
    return SdmxTimePeriods.shift(time, n);
  }

  /**
   * Shift a {@code date}-like Instant. Without an explicit series period (see {@link Interval}
   * overload), use a one-day period.
   */
  public static Instant timeshift(Instant time, Long n) {
    if (time == null || n == null) {
      return null;
    }
    return timeshift(Interval.of(time, java.time.Duration.ofDays(1)), n).getStart();
  }

  public static OffsetDateTime timeshift(OffsetDateTime time, Long n) {
    if (time == null || n == null) {
      return null;
    }
    return time.plusDays(n);
  }

  public static ZonedDateTime timeshift(ZonedDateTime time, Long n) {
    if (time == null || n == null) {
      return null;
    }
    return time.plusDays(n);
  }

  public static ZonedDateTime at_zone(Instant op, String zone) {
    var zid = ZoneId.of(zone);
    return op.atZone(zid);
  }

  private static Interval truncate_time(Interval op, ChronoUnit unit, ZoneId zone) {
    var start = truncate_time(op.getStart(), unit, zone);
    return Interval.of(start, unit.getDuration());
  }

  public static Interval truncate_time(Interval op, String unit, String zone) {
    return truncate_time(op, toChronoUnit(unit), ZoneId.of(zone));
  }

  public static Interval truncate_time(Interval op, String unit) {
    return truncate_time(op, toChronoUnit(unit), ZoneId.systemDefault());
  }

  private static Instant truncate_time(Instant op, ChronoUnit unit, ZoneId zone) {
    var zonedOp = op.atZone(zone);
    return switch (unit) {
      case DAYS -> zonedOp.truncatedTo(ChronoUnit.DAYS).toInstant();
      case MONTHS -> zonedOp.withDayOfMonth(1).truncatedTo(ChronoUnit.DAYS).toInstant();
      case YEARS -> zonedOp.withDayOfYear(1).truncatedTo(ChronoUnit.DAYS).toInstant();
      case HOURS -> zonedOp.truncatedTo(ChronoUnit.HOURS).toInstant();
      case MINUTES -> zonedOp.truncatedTo(ChronoUnit.MINUTES).toInstant();
      case SECONDS -> zonedOp.truncatedTo(ChronoUnit.SECONDS).toInstant();
      default -> throw new IllegalArgumentException("Unsupported unit: " + unit);
    };
  }

  public static Instant truncate_time(Instant op, String unit, String zone) {
    return truncate_time(op, toChronoUnit(unit), ZoneId.of(zone));
  }

  public static Instant truncate_time(Instant op, String unit) {
    return truncate_time(op, toChronoUnit(unit), ZoneOffset.UTC);
  }

  public static ZonedDateTime truncate_time(ZonedDateTime op, String unit) {
    ZoneId zone = op.getZone();
    return truncate_time(op.toInstant(), toChronoUnit(unit), zone).atZone(zone);
  }

  public static OffsetDateTime truncate_time(OffsetDateTime op, String unit) {
    var zoned = op.toZonedDateTime();
    return truncate_time(zoned.toInstant(), toChronoUnit(unit), zoned.getZone())
        .atOffset(op.getOffset());
  }

  private static ChronoUnit toChronoUnit(String unit) {
    return switch (unit.toLowerCase()) {
      case "day" -> ChronoUnit.DAYS;
      case "month" -> ChronoUnit.MONTHS;
      case "year" -> ChronoUnit.YEARS;
      case "hour" -> ChronoUnit.HOURS;
      case "minute" -> ChronoUnit.MINUTES;
      case "second" -> ChronoUnit.SECONDS;
      default -> throw new IllegalArgumentException("Unsupported unit: " + unit);
    };
  }

  public Map<String, List<Method>> getFunctions() {
    Map<String, List<Method>> functions = new java.util.LinkedHashMap<>();
    functions.put(
        "addition",
        List.of(
            Fun.<Instant, PeriodDuration>toMethod(TemporalFunctionsProvider::addition),
            Fun.<ZonedDateTime, PeriodDuration>toMethod(TemporalFunctionsProvider::addition),
            Fun.<OffsetDateTime, PeriodDuration>toMethod(TemporalFunctionsProvider::addition),
            Fun.<PeriodDuration, Instant>toMethod(TemporalFunctionsProvider::addition),
            Fun.<PeriodDuration, ZonedDateTime>toMethod(TemporalFunctionsProvider::addition),
            Fun.<PeriodDuration, OffsetDateTime>toMethod(TemporalFunctionsProvider::addition)));
    functions.put(
        "subtraction",
        List.of(
            Fun.<Instant, PeriodDuration>toMethod(TemporalFunctionsProvider::subtraction),
            Fun.<ZonedDateTime, PeriodDuration>toMethod(TemporalFunctionsProvider::subtraction),
            Fun.<OffsetDateTime, PeriodDuration>toMethod(TemporalFunctionsProvider::subtraction),
            Fun.<PeriodDuration, Instant>toMethod(TemporalFunctionsProvider::subtraction),
            Fun.<PeriodDuration, ZonedDateTime>toMethod(TemporalFunctionsProvider::subtraction),
            Fun.<PeriodDuration, OffsetDateTime>toMethod(TemporalFunctionsProvider::subtraction),
            Fun.<Instant, Instant>toMethod(TemporalFunctionsProvider::subtraction),
            Fun.<Instant, ZonedDateTime>toMethod(TemporalFunctionsProvider::subtraction),
            Fun.<Instant, OffsetDateTime>toMethod(TemporalFunctionsProvider::subtraction),
            Fun.<ZonedDateTime, Instant>toMethod(TemporalFunctionsProvider::subtraction),
            Fun.<ZonedDateTime, ZonedDateTime>toMethod(TemporalFunctionsProvider::subtraction),
            Fun.<ZonedDateTime, OffsetDateTime>toMethod(TemporalFunctionsProvider::subtraction),
            Fun.<OffsetDateTime, Instant>toMethod(TemporalFunctionsProvider::subtraction),
            Fun.<OffsetDateTime, ZonedDateTime>toMethod(TemporalFunctionsProvider::subtraction),
            Fun.<OffsetDateTime, OffsetDateTime>toMethod(TemporalFunctionsProvider::subtraction)));
    functions.put(
        "multiplication",
        List.of(
            Fun.<PeriodDuration, Long>toMethod(TemporalFunctionsProvider::multiplication),
            Fun.<Long, PeriodDuration>toMethod(TemporalFunctionsProvider::multiplication)));
    functions.put(
        "timeshift",
        List.of(
            Fun.<Interval, Long>toMethod(TemporalFunctionsProvider::timeshift),
            Fun.<Instant, Long>toMethod(TemporalFunctionsProvider::timeshift),
            Fun.<OffsetDateTime, Long>toMethod(TemporalFunctionsProvider::timeshift),
            Fun.<ZonedDateTime, Long>toMethod(TemporalFunctionsProvider::timeshift)));
    functions.put(
        "truncate_time",
        List.of(
            Fun.<Instant, String, String>toMethod(TemporalFunctionsProvider::truncate_time),
            Fun.<Instant, String>toMethod(TemporalFunctionsProvider::truncate_time),
            Fun.<ZonedDateTime, String>toMethod(TemporalFunctionsProvider::truncate_time),
            Fun.<OffsetDateTime, String>toMethod(TemporalFunctionsProvider::truncate_time),
            Fun.<Interval, String>toMethod(TemporalFunctionsProvider::truncate_time),
            Fun.<Interval, String, String>toMethod(TemporalFunctionsProvider::truncate_time)));
    functions.put("at_zone", List.of(Fun.toMethod(TemporalFunctionsProvider::at_zone)));
    functions.put(
        "period_indicator",
        List.of(Fun.<Interval>toMethod(TemporalFunctionsProvider::period_indicator)));
    functions.put(
        "time_agg", List.of(Fun.<Interval, String>toMethod(TemporalFunctionsProvider::time_agg)));
    functions.put(
        "getyear",
        List.of(
            Fun.<Instant>toMethod(TemporalFunctionsProvider::getyear),
            Fun.<OffsetDateTime>toMethod(TemporalFunctionsProvider::getyear),
            Fun.<ZonedDateTime>toMethod(TemporalFunctionsProvider::getyear),
            Fun.<Interval>toMethod(TemporalFunctionsProvider::getyear)));
    functions.put(
        "getmonth",
        List.of(
            Fun.<Instant>toMethod(TemporalFunctionsProvider::getmonth),
            Fun.<OffsetDateTime>toMethod(TemporalFunctionsProvider::getmonth),
            Fun.<ZonedDateTime>toMethod(TemporalFunctionsProvider::getmonth),
            Fun.<Interval>toMethod(TemporalFunctionsProvider::getmonth)));
    functions.put(
        "dayofmonth",
        List.of(
            Fun.<Instant>toMethod(TemporalFunctionsProvider::dayofmonth),
            Fun.<OffsetDateTime>toMethod(TemporalFunctionsProvider::dayofmonth),
            Fun.<ZonedDateTime>toMethod(TemporalFunctionsProvider::dayofmonth),
            Fun.<Interval>toMethod(TemporalFunctionsProvider::dayofmonth)));
    functions.put(
        "dayofyear",
        List.of(
            Fun.<Instant>toMethod(TemporalFunctionsProvider::dayofyear),
            Fun.<OffsetDateTime>toMethod(TemporalFunctionsProvider::dayofyear),
            Fun.<ZonedDateTime>toMethod(TemporalFunctionsProvider::dayofyear),
            Fun.<Interval>toMethod(TemporalFunctionsProvider::dayofyear)));
    functions.put(
        "datediff",
        List.of(
            Fun.<Instant, Instant>toMethod(TemporalFunctionsProvider::datediff),
            Fun.<Instant, Interval>toMethod(TemporalFunctionsProvider::datediff),
            Fun.<Interval, Instant>toMethod(TemporalFunctionsProvider::datediff),
            Fun.<Interval, Interval>toMethod(TemporalFunctionsProvider::datediff),
            Fun.<OffsetDateTime, OffsetDateTime>toMethod(TemporalFunctionsProvider::datediff),
            Fun.<ZonedDateTime, ZonedDateTime>toMethod(TemporalFunctionsProvider::datediff)));
    functions.put(
        "dateadd",
        List.of(
            Fun.<Instant, Long, String>toMethod(TemporalFunctionsProvider::dateadd),
            Fun.<OffsetDateTime, Long, String>toMethod(TemporalFunctionsProvider::dateadd),
            Fun.<ZonedDateTime, Long, String>toMethod(TemporalFunctionsProvider::dateadd),
            Fun.<Interval, Long, String>toMethod(TemporalFunctionsProvider::dateadd)));
    functions.put("daytoyear", List.of(Fun.<Long>toMethod(TemporalFunctionsProvider::daytoyear)));
    functions.put("daytomonth", List.of(Fun.<Long>toMethod(TemporalFunctionsProvider::daytomonth)));
    functions.put(
        "yeartoday", List.of(Fun.<PeriodDuration>toMethod(TemporalFunctionsProvider::yeartoday)));
    functions.put(
        "monthtoday", List.of(Fun.<PeriodDuration>toMethod(TemporalFunctionsProvider::monthtoday)));
    return functions;
  }
}
