package fr.insee.vtl.model.time;

import java.time.Instant;
import java.time.LocalDate;
import java.time.Period;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.threeten.extra.Interval;
import org.threeten.extra.PeriodDuration;

/**
 * SDMX / VTL time-period helpers: parse codes into half-open {@link Interval}s, map frequencies to
 * duration indicators ({@code A}/{@code Q}/…), aggregate periods, and generate fill sequences.
 */
public final class SdmxTimePeriods {

  private static final ZoneOffset UTC = ZoneOffset.UTC;

  private static final Pattern YEAR = Pattern.compile("^(\\d{4})$");
  private static final Pattern QUARTER =
      Pattern.compile("^(\\d{4})-?Q([1-4])$", Pattern.CASE_INSENSITIVE);
  private static final Pattern SEMESTER =
      Pattern.compile("^(\\d{4})-?S([12])$", Pattern.CASE_INSENSITIVE);
  private static final Pattern MONTH_SDMX =
      Pattern.compile("^(\\d{4})M(0?[1-9]|1[0-2])$", Pattern.CASE_INSENSITIVE);
  private static final Pattern MONTH_ISO = Pattern.compile("^(\\d{4})-(\\d{2})$");

  /** Annual period written as month range, e.g. {@code 2010M1/2010M12}. */
  private static final Pattern YEAR_AS_MONTH_RANGE =
      Pattern.compile("^(\\d{4})M(0?1)/\\1M(0?12)$", Pattern.CASE_INSENSITIVE);

  private SdmxTimePeriods() {}

  public static Interval parse(String value) {
    return parse(value, null);
  }

  public static Interval parse(String value, String mask) {
    if (value == null) {
      return null;
    }
    String trimmed = value.trim();
    if (trimmed.isEmpty()) {
      throw new IllegalArgumentException("empty time period");
    }
    try {
      return Interval.parse(trimmed);
    } catch (RuntimeException ignored) {
      // fall through
    }
    Interval sdmx = parseSdmx(trimmed);
    if (sdmx != null) {
      return sdmx;
    }
    String hint = mask == null || mask.isEmpty() ? "" : " (mask " + mask + ")";
    throw new IllegalArgumentException("unsupported time period '" + value + "'" + hint);
  }

  public static Interval tryParse(String value) {
    try {
      return parse(value);
    } catch (RuntimeException e) {
      return null;
    }
  }

  /**
   * Parses a duration indicator code ({@code A}/{@code Y}/{@code S}/{@code Q}/{@code M}/{@code
   * W}/{@code D}) or an ISO-8601 duration into {@link PeriodDuration}.
   */
  public static PeriodDuration parseDuration(String value) {
    if (value == null) {
      return null;
    }
    String trimmed = value.trim();
    if (trimmed.isEmpty()) {
      throw new IllegalArgumentException("empty duration");
    }
    PeriodDuration fromCode = durationFromIndicator(trimmed);
    if (fromCode != null) {
      return fromCode;
    }
    return PeriodDuration.parse(trimmed).normalizedYears().normalizedStandardDays();
  }

  public static PeriodDuration tryParseDuration(String value) {
    try {
      return parseDuration(value);
    } catch (RuntimeException e) {
      return null;
    }
  }

  /** Maps indicator tokens used by {@code dateadd} / {@code cast(..., duration)}. */
  public static PeriodDuration durationFromIndicator(String periodInd) {
    String code = normalizePeriodIndicator(periodInd);
    if (code == null || code.isEmpty()) {
      return null;
    }
    return switch (code) {
      case "A", "Y" -> PeriodDuration.of(Period.ofYears(1));
      case "S" -> PeriodDuration.of(Period.ofMonths(6));
      case "Q" -> PeriodDuration.of(Period.ofMonths(3));
      case "M" -> PeriodDuration.of(Period.ofMonths(1));
      case "W" -> PeriodDuration.of(Period.ofDays(7));
      case "D" -> PeriodDuration.of(Period.ofDays(1));
      default -> null;
    };
  }

  /** Frequency code of a time period ({@code A}/{@code Q}/{@code S}/{@code M}/{@code D}). */
  public static String indicatorCode(Interval period) {
    if (period == null) {
      return null;
    }
    LocalDate start = period.getStart().atZone(UTC).toLocalDate();
    LocalDate end = period.getEnd().atZone(UTC).toLocalDate();
    long months = Period.between(start, end).toTotalMonths();
    long days = java.time.temporal.ChronoUnit.DAYS.between(start, end);
    if (months == 12 && start.getDayOfMonth() == 1 && end.getDayOfMonth() == 1) {
      return "A";
    }
    if (months == 6 && start.getDayOfMonth() == 1 && end.getDayOfMonth() == 1) {
      return "S";
    }
    if (months == 3 && start.getDayOfMonth() == 1 && end.getDayOfMonth() == 1) {
      return "Q";
    }
    if (months == 1 && start.getDayOfMonth() == 1 && end.getDayOfMonth() == 1) {
      return "M";
    }
    if (days == 7) {
      return "W";
    }
    if (days == 1) {
      return "D";
    }
    // Fall back: prefer calendar months when aligned.
    if (start.getDayOfMonth() == 1 && end.getDayOfMonth() == 1 && months > 0) {
      if (months % 12 == 0) {
        return "A";
      }
      if (months % 6 == 0) {
        return "S";
      }
      if (months % 3 == 0) {
        return "Q";
      }
      return "M";
    }
    return "D";
  }

  public static PeriodDuration periodIndicator(Interval period) {
    if (period == null) {
      return null;
    }
    return Objects.requireNonNull(durationFromIndicator(indicatorCode(period)));
  }

  /**
   * Rolls a period up to the target indicator (e.g. quarter {@code 2010Q2} -> year {@code 2010}).
   */
  public static Interval aggregateTo(Interval period, String periodIndTo) {
    if (period == null) {
      return null;
    }
    String to = normalizePeriodIndicator(periodIndTo);
    LocalDate start = period.getStart().atZone(UTC).toLocalDate();
    return switch (to) {
      case "A", "Y" -> ofMonths(start.getYear(), 1, 12);
      case "S" -> {
        int s = start.getMonthValue() <= 6 ? 1 : 7;
        yield ofMonths(start.getYear(), s, 6);
      }
      case "Q" -> {
        int qStart = ((start.getMonthValue() - 1) / 3) * 3 + 1;
        yield ofMonths(start.getYear(), qStart, 3);
      }
      case "M" -> ofMonths(start.getYear(), start.getMonthValue(), 1);
      case "D" -> {
        Instant s = start.atStartOfDay().toInstant(UTC);
        yield Interval.of(s, start.plusDays(1).atStartOfDay().toInstant(UTC));
      }
      default ->
          throw new IllegalArgumentException("unsupported time_agg period '" + periodIndTo + "'");
    };
  }

  /** Lexical SDMX-ish form for a period (year / {@code 2010Q1} / {@code 2010M01}). */
  public static String formatCode(Interval period) {
    if (period == null) {
      return null;
    }
    String code = indicatorCode(period);
    LocalDate start = period.getStart().atZone(UTC).toLocalDate();
    return switch (code) {
      case "A" -> String.valueOf(start.getYear());
      case "S" -> start.getYear() + "S" + (start.getMonthValue() <= 6 ? 1 : 2);
      case "Q" -> start.getYear() + "Q" + ((start.getMonthValue() - 1) / 3 + 1);
      case "M" -> start.getYear() + "M" + String.format(Locale.ROOT, "%02d", start.getMonthValue());
      default -> period.toString();
    };
  }

  /**
   * Inclusive sequence of periods from {@code min} to {@code max} with the frequency of {@code
   * sample}.
   */
  public static List<Interval> sequence(Interval min, Interval max, Interval sample) {
    if (min == null || max == null || sample == null) {
      return List.of();
    }
    String freq = indicatorCode(sample);
    Interval cursor = align(min, freq);
    Interval end = align(max, freq);
    if (cursor.getStart().isAfter(end.getStart())) {
      return List.of();
    }
    List<Interval> out = new ArrayList<>();
    while (!cursor.getStart().isAfter(end.getStart())) {
      out.add(cursor);
      cursor = next(cursor, freq);
    }
    return out;
  }

  public static Interval next(Interval period, String frequency) {
    String freq = normalizePeriodIndicator(frequency);
    LocalDate start = period.getStart().atZone(UTC).toLocalDate();
    return switch (freq) {
      case "A", "Y" -> ofMonths(start.getYear() + 1, 1, 12);
      case "S" -> {
        if (start.getMonthValue() <= 6) {
          yield ofMonths(start.getYear(), 7, 6);
        }
        yield ofMonths(start.getYear() + 1, 1, 6);
      }
      case "Q" -> {
        int q = (start.getMonthValue() - 1) / 3 + 1;
        int nextQ = q == 4 ? 1 : q + 1;
        int year = q == 4 ? start.getYear() + 1 : start.getYear();
        yield ofMonths(year, (nextQ - 1) * 3 + 1, 3);
      }
      case "M" -> {
        LocalDate n = start.plusMonths(1);
        yield ofMonths(n.getYear(), n.getMonthValue(), 1);
      }
      case "D" -> {
        LocalDate n = start.plusDays(1);
        Instant s = n.atStartOfDay().toInstant(UTC);
        yield Interval.of(s, n.plusDays(1).atStartOfDay().toInstant(UTC));
      }
      default -> throw new IllegalArgumentException("unsupported frequency " + frequency);
    };
  }

  /** Previous period of the same frequency (inverse of {@link #next}). */
  public static Interval previous(Interval period, String frequency) {
    String freq = normalizePeriodIndicator(frequency);
    LocalDate start = period.getStart().atZone(UTC).toLocalDate();
    return switch (freq) {
      case "A", "Y" -> ofMonths(start.getYear() - 1, 1, 12);
      case "S" -> {
        if (start.getMonthValue() <= 6) {
          yield ofMonths(start.getYear() - 1, 7, 6);
        }
        yield ofMonths(start.getYear(), 1, 6);
      }
      case "Q" -> {
        int q = (start.getMonthValue() - 1) / 3 + 1;
        int prevQ = q == 1 ? 4 : q - 1;
        int year = q == 1 ? start.getYear() - 1 : start.getYear();
        yield ofMonths(year, (prevQ - 1) * 3 + 1, 3);
      }
      case "M" -> {
        LocalDate n = start.minusMonths(1);
        yield ofMonths(n.getYear(), n.getMonthValue(), 1);
      }
      case "D" -> {
        LocalDate n = start.minusDays(1);
        Instant s = n.atStartOfDay().toInstant(UTC);
        yield Interval.of(s, start.atStartOfDay().toInstant(UTC));
      }
      default -> throw new IllegalArgumentException("unsupported frequency " + frequency);
    };
  }

  /** Shifts a period by {@code n} steps of its own frequency ({@code timeshift}). */
  public static Interval shift(Interval period, long n) {
    if (period == null) {
      return null;
    }
    String freq = indicatorCode(period);
    Interval cursor = period;
    if (n > 0) {
      for (long i = 0; i < n; i++) {
        cursor = next(cursor, freq);
      }
    } else if (n < 0) {
      for (long i = 0; i < -n; i++) {
        cursor = previous(cursor, freq);
      }
    }
    return cursor;
  }

  public static Interval align(Interval period, String frequency) {
    return aggregateTo(period, frequency);
  }

  public static String normalizePeriodIndicator(String periodInd) {
    if (periodInd == null) {
      return null;
    }
    String code = periodInd.trim();
    if (code.length() >= 2 && code.startsWith("\"") && code.endsWith("\"")) {
      code = code.substring(1, code.length() - 1);
    }
    return code.toUpperCase(Locale.ROOT);
  }

  private static Interval parseSdmx(String code) {
    Matcher yearRange = YEAR_AS_MONTH_RANGE.matcher(code);
    if (yearRange.matches()) {
      int y = Integer.parseInt(yearRange.group(1));
      return ofMonths(y, 1, 12);
    }
    // Generic start/end SDMX codes: 2010M1/2010M12, 2010Q1/2010Q2, …
    int slash = code.indexOf('/');
    if (slash > 0 && slash < code.length() - 1) {
      Interval left = parseSdmx(code.substring(0, slash));
      Interval right = parseSdmx(code.substring(slash + 1));
      if (left != null && right != null) {
        return Interval.of(left.getStart(), right.getEnd());
      }
    }
    Matcher year = YEAR.matcher(code);
    if (year.matches()) {
      int y = Integer.parseInt(year.group(1));
      return ofMonths(y, 1, 12);
    }
    Matcher quarter = QUARTER.matcher(code);
    if (quarter.matches()) {
      int y = Integer.parseInt(quarter.group(1));
      int q = Integer.parseInt(quarter.group(2));
      int startMonth = (q - 1) * 3 + 1;
      return ofMonths(y, startMonth, 3);
    }
    Matcher semester = SEMESTER.matcher(code);
    if (semester.matches()) {
      int y = Integer.parseInt(semester.group(1));
      int s = Integer.parseInt(semester.group(2));
      int startMonth = (s - 1) * 6 + 1;
      return ofMonths(y, startMonth, 6);
    }
    Matcher monthSdmx = MONTH_SDMX.matcher(code);
    if (monthSdmx.matches()) {
      int y = Integer.parseInt(monthSdmx.group(1));
      int m = Integer.parseInt(monthSdmx.group(2));
      return ofMonths(y, m, 1);
    }
    Matcher monthIso = MONTH_ISO.matcher(code);
    if (monthIso.matches()) {
      int y = Integer.parseInt(monthIso.group(1));
      int m = Integer.parseInt(monthIso.group(2));
      if (m >= 1 && m <= 12) {
        return ofMonths(y, m, 1);
      }
    }
    return null;
  }

  private static Interval ofMonths(int year, int startMonth, int monthCount) {
    LocalDate start = LocalDate.of(year, startMonth, 1);
    Instant startInstant = start.atStartOfDay().toInstant(UTC);
    Instant endInstant = start.plusMonths(monthCount).atStartOfDay().toInstant(UTC);
    return Interval.of(startInstant, endInstant);
  }
}
