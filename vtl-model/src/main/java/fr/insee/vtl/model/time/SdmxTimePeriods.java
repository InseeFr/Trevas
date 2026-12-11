package fr.insee.vtl.model.time;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.threeten.extra.Interval;

/**
 * Parses SDMX-style time-period codes into {@link Interval} values (half-open {@code [start,
 * end)}).
 *
 * <p>Supports common codes such as {@code 2020}, {@code 2020Q2}, {@code 2020S1}, {@code 2020M01},
 * {@code 2020-01}, plus ISO-8601 intervals accepted by {@link Interval#parse(CharSequence)}.
 */
public final class SdmxTimePeriods {

  private static final ZoneOffset UTC = ZoneOffset.UTC;

  private static final Pattern YEAR = Pattern.compile("^(\\d{4})$");
  private static final Pattern QUARTER =
      Pattern.compile("^(\\d{4})Q([1-4])$", Pattern.CASE_INSENSITIVE);
  private static final Pattern SEMESTER =
      Pattern.compile("^(\\d{4})S([12])$", Pattern.CASE_INSENSITIVE);
  private static final Pattern MONTH_SDMX =
      Pattern.compile("^(\\d{4})M(0?[1-9]|1[0-2])$", Pattern.CASE_INSENSITIVE);
  private static final Pattern MONTH_ISO = Pattern.compile("^(\\d{4})-(\\d{2})$");

  private SdmxTimePeriods() {}

  /**
   * Parses a time-period lexical form. Tries ISO interval first, then SDMX codes. Optional {@code
   * mask} currently only documents intent (SDMX codes are recognized without a mask).
   */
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
      // fall through to SDMX codes
    }
    Interval sdmx = parseSdmx(trimmed);
    if (sdmx != null) {
      return sdmx;
    }
    String hint = mask == null || mask.isEmpty() ? "" : " (mask " + mask + ")";
    throw new IllegalArgumentException("unsupported time period '" + value + "'" + hint);
  }

  /** Best-effort parse; returns {@code null} instead of throwing. */
  public static Interval tryParse(String value) {
    try {
      return parse(value);
    } catch (RuntimeException e) {
      return null;
    }
  }

  private static Interval parseSdmx(String code) {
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

  /** Normalizes period-indicator tokens used with {@code dateadd} (D/W/M/Q/S/A/Y). */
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
}
