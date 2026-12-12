package fr.insee.vtl.engine.expressions;

import fr.insee.vtl.engine.exceptions.CastException;
import fr.insee.vtl.engine.exceptions.InvalidArgumentException;
import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.model.Positioned;
import fr.insee.vtl.model.ResolvableExpression;
import fr.insee.vtl.model.exceptions.VtlScriptException;
import fr.insee.vtl.model.time.SdmxTimePeriods;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Map;
import org.threeten.extra.Interval;
import org.threeten.extra.PeriodDuration;

public class CastExpression extends ResolvableExpression {

  private final Class<?> target;
  private final ResolvableExpression expr;

  private final String isNotSupported = " is not supported";

  public CastExpression(
      Positioned position, ResolvableExpression expr, String mask, Class<?> target)
      throws VtlScriptException {
    super(position);
    this.target = target;
    var source = expr.getType();
    if (source.equals(target)) {
      this.expr = expr;
    } else {
      if (String.class.equals(source)) {
        this.expr = castString(expr, mask);
      } else if (Boolean.class.equals(source)) {
        this.expr = castBoolean(expr);
      } else if (Long.class.equals(source)) {
        this.expr = castLong(expr);
      } else if (Double.class.equals(source)) {
        this.expr = castDouble(expr);
      } else if (Instant.class.equals(source)) {
        if (mask == null || mask.isEmpty()) {
          throw new InvalidArgumentException("cannot cast date: no mask specified", position);
        }
        this.expr = castInstant(expr, mask);
      } else if (PeriodDuration.class.equals(source)) {
        this.expr = castPeriodDuration(expr);
      } else if (Interval.class.equals(source)) {
        this.expr = castInterval(expr);
      } else if (OffsetDateTime.class.equals(source)) {
        this.expr = castOffsetDateTime(expr, mask);
      } else
        throw new VtlScriptException(
            "cast unsupported on expression of type: " + expr.getType(), position);
    }
  }

  private ResolvableExpression castPeriodDuration(ResolvableExpression expr) {
    if (!String.class.equals(getType())) {
      throw new VtlRuntimeException(
          new CastException("Cast duration to " + getType() + isNotSupported, this));
    }
    return ResolvableExpression.withType(String.class)
        .withPosition(expr)
        .using(
            context -> {
              PeriodDuration value = (PeriodDuration) expr.resolve(context);
              return value == null ? null : value.toString();
            });
  }

  private ResolvableExpression castInterval(ResolvableExpression expr) {
    if (!String.class.equals(getType())) {
      throw new VtlRuntimeException(
          new CastException("Cast time_period to " + getType() + isNotSupported, this));
    }
    return ResolvableExpression.withType(String.class)
        .withPosition(expr)
        .using(
            context -> {
              Interval value = (Interval) expr.resolve(context);
              // SDMX-aligned periods become compact codes (2020Q2); else ISO interval text.
              return value == null ? null : SdmxTimePeriods.formatCode(value);
            });
  }

  private ResolvableExpression castOffsetDateTime(ResolvableExpression expr, String mask) {
    if (!String.class.equals(getType())) {
      throw new VtlRuntimeException(
          new CastException("Cast time to " + getType() + isNotSupported, this));
    }
    return ResolvableExpression.withType(String.class)
        .withPosition(expr)
        .using(
            context -> {
              OffsetDateTime value = (OffsetDateTime) expr.resolve(context);
              if (value == null) {
                return null;
              }
              if (mask == null || mask.isEmpty()) {
                return value.toString();
              }
              try {
                return DateTimeFormatter.ofPattern(mask).format(value);
              } catch (Exception e) {
                throw new VtlRuntimeException(
                    new CastException("Failed to cast time to string", e, CastExpression.this));
              }
            });
  }

  public ResolvableExpression castBoolean(ResolvableExpression expr) {
    var outputClass = getType();
    if (outputClass.equals(String.class)) {
      return ResolvableExpression.withType(String.class)
          .withPosition(expr)
          .using(
              context -> {
                Boolean exprValue = (Boolean) expr.resolve(context);
                if (exprValue == null) return null;
                return exprValue.toString();
              });
    } else if (outputClass.equals(Long.class)) {
      return ResolvableExpression.withType(Long.class)
          .withPosition(expr)
          .using(
              context -> {
                Boolean exprValue = (Boolean) expr.resolve(context);
                if (exprValue == null) return null;
                return exprValue ? 1L : 0L;
              });
    } else if (outputClass.equals(Double.class)) {
      return ResolvableExpression.withType(Double.class)
          .withPosition(expr)
          .using(
              context -> {
                Boolean exprValue = (Boolean) expr.resolve(context);
                if (exprValue == null) return null;
                return exprValue ? 1D : 0D;
              });
    }
    throw new VtlRuntimeException(
        new CastException("Cast Boolean to " + outputClass + isNotSupported, this));
  }

  private ResolvableExpression castDouble(ResolvableExpression expr) {
    var outputClass = getType();
    if (outputClass.equals(String.class))
      return ResolvableExpression.withType(String.class)
          .withPosition(expr)
          .using(
              context -> {
                Double exprValue = (Double) expr.resolve(context);
                if (exprValue == null) return null;
                return exprValue.toString();
              });
    if (outputClass.equals(Long.class))
      return ResolvableExpression.withType(Long.class)
          .withPosition(expr)
          .using(
              context -> {
                Double exprValue = (Double) expr.resolve(context);
                if (exprValue == null) return null;
                if (exprValue % 1 != 0)
                  throw new VtlRuntimeException(
                      new CastException(
                          exprValue + " can not be casted into integer", CastExpression.this));
                return exprValue.longValue();
              });
    if (outputClass.equals(Double.class))
      return ResolvableExpression.withType(Double.class)
          .withPosition(expr)
          .using(context -> (Double) expr.resolve(context));
    if (outputClass.equals(Boolean.class))
      return ResolvableExpression.withType(Boolean.class)
          .withPosition(expr)
          .using(
              context -> {
                Double exprValue = (Double) expr.resolve(context);
                if (exprValue == null) return null;
                return !exprValue.equals(0D);
              });
    throw new VtlRuntimeException(
        new CastException("Cast Double to " + outputClass + isNotSupported, this));
  }

  private ResolvableExpression castInstant(ResolvableExpression expr, String mask) {
    var outputClass = getType();
    if (outputClass.equals(String.class))
      return ResolvableExpression.withType(String.class)
          .withPosition(expr)
          .using(
              context -> {
                try {
                  var value = expr.resolve(context);
                  Instant exprValue;
                  if (value instanceof LocalDate date) {
                    exprValue = date.atStartOfDay().toInstant(ZoneOffset.UTC);
                  } else {
                    exprValue = (Instant) value;
                  }
                  if (exprValue == null) return null;
                  DateTimeFormatter maskFormatter = DateTimeFormatter.ofPattern(mask);
                  return maskFormatter.format(exprValue.atOffset(ZoneOffset.UTC));
                } catch (Exception e) {
                  throw new VtlRuntimeException(
                      new CastException("Failed to cast date to string", e, CastExpression.this));
                }
              });
    throw new VtlRuntimeException(
        new CastException("Cast Date to " + outputClass + isNotSupported, this));
  }

  private ResolvableExpression castLong(ResolvableExpression expr) {
    var outputClass = getType();
    if (outputClass.equals(String.class))
      return ResolvableExpression.withType(String.class)
          .withPosition(expr)
          .using(
              context -> {
                Long exprValue = (Long) expr.resolve(context);
                if (exprValue == null) return null;
                return exprValue.toString();
              });
    if (outputClass.equals(Double.class))
      return ResolvableExpression.withType(Double.class)
          .withPosition(expr)
          .using(
              context -> {
                Long exprValue = (Long) expr.resolve(context);
                if (exprValue == null) return null;
                return Double.valueOf(exprValue);
              });
    if (outputClass.equals(Boolean.class))
      return ResolvableExpression.withType(Boolean.class)
          .withPosition(expr)
          .using(
              context -> {
                Long exprValue = (Long) expr.resolve(context);
                if (exprValue == null) return null;
                return !exprValue.equals(0L);
              });
    throw new VtlRuntimeException(
        new CastException("Cast Long to " + outputClass + isNotSupported, this));
  }

  private ResolvableExpression castString(ResolvableExpression expr, String mask) {
    var outputClass = getType();
    if (outputClass.equals(Long.class)) {
      return ResolvableExpression.withType(Long.class)
          .withPosition(expr)
          .using(
              context -> {
                String exprValue = null;
                try {
                  exprValue = (String) expr.resolve(context);
                  if (exprValue == null) return null;
                  if (exprValue.isEmpty()) {
                    throw new VtlRuntimeException(
                        new CastException(
                            "Cannot cast empty string \"\" to integer", CastExpression.this));
                  }
                  return Long.valueOf(exprValue);
                } catch (VtlRuntimeException e) {
                  // Re-throw VtlRuntimeException as-is
                  throw e;
                } catch (NumberFormatException e) {
                  String value = exprValue != null ? exprValue : "null";
                  throw new VtlRuntimeException(
                      new CastException(
                          "Failed to cast string \"" + value + "\" to integer",
                          e,
                          CastExpression.this));
                }
              });
    } else if (outputClass.equals(Double.class)) {
      return ResolvableExpression.withType(Double.class)
          .withPosition(expr)
          .using(
              context -> {
                String exprValue = null;
                try {
                  exprValue = (String) expr.resolve(context);
                  if (exprValue == null) return null;
                  if (exprValue.isEmpty()) {
                    throw new VtlRuntimeException(
                        new CastException(
                            "Cannot cast empty string \"\" to number", CastExpression.this));
                  }
                  return Double.valueOf(exprValue);
                } catch (VtlRuntimeException e) {
                  // Re-throw VtlRuntimeException as-is
                  throw e;
                } catch (NumberFormatException e) {
                  String value = exprValue != null ? exprValue : "null";
                  throw new VtlRuntimeException(
                      new CastException(
                          "Failed to cast string \"" + value + "\" to number",
                          e,
                          CastExpression.this));
                }
              });
    } else if (outputClass.equals(Boolean.class)) {
      return ResolvableExpression.withType(Boolean.class)
          .withPosition(expr)
          .using(
              context -> {
                String exprValue = (String) expr.resolve(context);
                if (exprValue == null) return null;
                return Boolean.valueOf(exprValue);
              });
    } else if (outputClass.equals(Instant.class)) {
      return ResolvableExpression.withType(Instant.class)
          .withPosition(expr)
          .using(
              context -> {
                String exprValue = null;
                try {
                  if (mask == null) return null;
                  exprValue = (String) expr.resolve(context);
                  if (exprValue == null) return null;
                  if (exprValue.isEmpty()) {
                    throw new VtlRuntimeException(
                        new CastException(
                            "Cannot cast empty string \"\" to date (mask: \"" + mask + "\")",
                            CastExpression.this));
                  }
                  // The spec is pretty vague about date and time. Apparently, date is a point
                  // in time so a good Java representation is Instant. But date can be created
                  // using only year/month and date mask, leaving any time information.
                  DateTimeFormatter maskFormatter =
                      DateTimeFormatter.ofPattern(mask).withZone(ZoneOffset.UTC);
                  try {
                    return LocalDateTime.parse(exprValue, maskFormatter).toInstant(ZoneOffset.UTC);
                  } catch (DateTimeParseException dtp) {
                    return LocalDate.parse(exprValue, maskFormatter)
                        .atStartOfDay()
                        .toInstant(ZoneOffset.UTC);
                  }
                } catch (VtlRuntimeException e) {
                  // Re-throw VtlRuntimeException as-is
                  throw e;
                } catch (Exception e) {
                  String value = exprValue != null ? exprValue : "null";
                  throw new VtlRuntimeException(
                      new CastException(
                          "Failed to cast string \""
                              + value
                              + "\" to date with mask \""
                              + mask
                              + "\"",
                          e,
                          CastExpression.this));
                }
              });
    } else if (outputClass.equals(PeriodDuration.class)) {
      return ResolvableExpression.withType(PeriodDuration.class)
          .withPosition(expr)
          .using(
              context -> {
                try {
                  String value = (String) expr.tryCast(String.class).resolve(context);
                  if (value == null) {
                    return null;
                  }
                  return SdmxTimePeriods.parseDuration(value);
                } catch (Exception e) {
                  throw new VtlRuntimeException(
                      new CastException(
                          "Failed to cast string to duration", e, CastExpression.this));
                }
              });
    } else if (outputClass.equals(Interval.class)) {
      return ResolvableExpression.withType(Interval.class)
          .withPosition(expr)
          .using(
              context -> {
                try {
                  String value = (String) expr.tryCast(String.class).resolve(context);
                  if (value == null) {
                    return null;
                  }
                  return SdmxTimePeriods.parse(value, mask);
                } catch (Exception e) {
                  throw new VtlRuntimeException(
                      new CastException(
                          "Failed to cast string to time_period", e, CastExpression.this));
                }
              });
    } else if (outputClass.equals(OffsetDateTime.class)) {
      return ResolvableExpression.withType(OffsetDateTime.class)
          .withPosition(expr)
          .using(
              context -> {
                try {
                  String value = (String) expr.tryCast(String.class).resolve(context);
                  if (value == null) {
                    return null;
                  }
                  return parseOffsetDateTime(value, mask);
                } catch (Exception e) {
                  throw new VtlRuntimeException(
                      new CastException("Failed to cast string to time", e, CastExpression.this));
                }
              });
    } else {
      throw new VtlRuntimeException(
          new CastException("Cast String to " + outputClass + isNotSupported, this));
    }
  }

  private static OffsetDateTime parseOffsetDateTime(String value, String mask) {
    if (mask != null && !mask.isEmpty()) {
      DateTimeFormatter formatter = DateTimeFormatter.ofPattern(mask).withZone(ZoneOffset.UTC);
      try {
        return LocalDateTime.parse(value, formatter).atOffset(ZoneOffset.UTC);
      } catch (DateTimeParseException ignored) {
        // fall through to date-only mask
      }
      try {
        return LocalDate.parse(value, formatter).atStartOfDay().atOffset(ZoneOffset.UTC);
      } catch (DateTimeParseException e) {
        throw new IllegalArgumentException(
            "Failed to cast string \"" + value + "\" to time with mask \"" + mask + "\"", e);
      }
    }
    try {
      return OffsetDateTime.parse(value);
    } catch (RuntimeException ignored) {
      // fall through
    }
    try {
      return Instant.parse(value).atOffset(ZoneOffset.UTC);
    } catch (RuntimeException ignored) {
      // fall through
    }
    return LocalDate.parse(value).atStartOfDay().atOffset(ZoneOffset.UTC);
  }

  @Override
  public Object resolve(Map<String, Object> context) {
    return expr.resolve(context);
  }

  @Override
  public Class<?> getType() {
    return target;
  }
}
