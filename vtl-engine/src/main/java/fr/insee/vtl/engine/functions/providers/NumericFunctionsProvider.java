package fr.insee.vtl.engine.functions.providers;

import com.github.hervian.reflection.Fun;
import fr.insee.vtl.engine.utils.FiniteDoubles;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * Native numeric scalar functions ({@code ceil}, {@code floor}, {@code round}, {@code random}, …).
 */
public final class NumericFunctionsProvider {

  public static Long ceil(Number value) {
    if (value == null) {
      return null;
    }
    return (long) Math.ceil(value.doubleValue());
  }

  public static Long floor(Number value) {
    if (value == null) {
      return null;
    }
    return (long) Math.floor(value.doubleValue());
  }

  public static Double abs(Number value) {
    if (value == null) {
      return null;
    }
    return FiniteDoubles.orNull(Math.abs(value.doubleValue()));
  }

  public static Double exp(Number value) {
    if (value == null) {
      return null;
    }
    return FiniteDoubles.orNull(Math.exp(value.doubleValue()));
  }

  public static Double ln(Number value) {
    if (value == null) {
      return null;
    }
    return FiniteDoubles.orNull(Math.log(value.doubleValue()));
  }

  public static Double sqrt(Number value) {
    if (value == null) {
      return null;
    }
    double v = value.doubleValue();
    // VTL / BdI: null for negative or NaN (not an error).
    if (Double.isNaN(v) || v < 0) {
      return null;
    }
    return Math.sqrt(v);
  }

  /** Omitted / {@code _} numDigit: result type is integer (VTL 2.1 Rounding). */
  public static Long round(Number value) {
    if (value == null) {
      return null;
    }
    BigDecimal bd = new BigDecimal(Double.toString(value.doubleValue()));
    return bd.setScale(0, RoundingMode.HALF_UP).longValue();
  }

  public static Double round(Number value, Long decimal) {
    if (value == null) {
      return null;
    }
    if (decimal == null) {
      return round(value).doubleValue();
    }
    BigDecimal bd = new BigDecimal(Double.toString(value.doubleValue()));
    bd = bd.setScale(decimal.intValue(), RoundingMode.HALF_UP);
    return bd.doubleValue();
  }

  /** Omitted / {@code _} numDigit: result type is integer (VTL 2.1 Truncation). */
  public static Long trunc(Number value) {
    if (value == null) {
      return null;
    }
    BigDecimal bd = new BigDecimal(Double.toString(value.doubleValue()));
    return bd.setScale(0, RoundingMode.DOWN).longValue();
  }

  public static Double trunc(Number value, Long decimal) {
    if (value == null) {
      return null;
    }
    if (decimal == null) {
      return trunc(value).doubleValue();
    }
    BigDecimal bd = new BigDecimal(Double.toString(value.doubleValue()));
    bd = bd.setScale(decimal.intValue(), RoundingMode.DOWN);
    return bd.doubleValue();
  }

  public static Long mod(Long left, Long right) {
    if (left == null || right == null) {
      return null;
    }
    if (right == 0L) {
      return left;
    }
    // Floor-modulo with divisor sign (same rule as the Number overload).
    return left - right * (long) Math.floor(left.doubleValue() / right.doubleValue());
  }

  public static Double mod(Number left, Number right) {
    if (left == null || right == null) {
      return null;
    }
    // Prefer integer overload when both are integral JVM types.
    if (isIntegral(left) && isIntegral(right)) {
      Long result = mod(left.longValue(), right.longValue());
      return result == null ? null : result.doubleValue();
    }
    double l = left.doubleValue();
    double r = right.doubleValue();
    if (Double.isNaN(l) || Double.isNaN(r)) {
      return null;
    }
    // VTL: return dividend when divisor is 0; remainder has the sign of the divisor
    // (floor-modulo), e.g. mod(5,-2) = -1, mod(-5,2) = 1.
    if (r == 0) {
      return FiniteDoubles.orNull(l);
    }
    return FiniteDoubles.orNull(l - r * Math.floor(l / r));
  }

  private static boolean isIntegral(Number n) {
    return n instanceof Long || n instanceof Integer || n instanceof Short || n instanceof Byte;
  }

  public static Double power(Number left, Number right) {
    if (left == null || right == null) {
      return null;
    }
    return FiniteDoubles.orNull(Math.pow(left.doubleValue(), right.doubleValue()));
  }

  public static Double random(Long left, Long right) {
    if (left == null || right == null) {
      return null;
    }
    Double res = null;
    Random random = new Random(left);
    for (int i = 0; i < right; i++) {
      res = random.nextDouble();
    }
    return res;
  }

  /** Seed may arrive as number (Double) from the engine; truncate toward zero like a cast. */
  public static Double random(Double left, Long right) {
    if (left == null) {
      return random((Long) null, right);
    }
    return random(left.longValue(), right);
  }

  /**
   * Logarithm of {@code num} in base {@code base}.
   *
   * <p>Call sites pass {@code log(num, base)} to match RM examples ({@code log(1024, 2) = 10}).
   */
  public static Double log(Number num, Number base) {
    if (num == null || base == null) {
      return null;
    }
    if (num.doubleValue() <= 0) throw new IllegalArgumentException("num must be positive");
    if (base.doubleValue() < 1)
      throw new IllegalArgumentException("base must be greater or equal than 1");
    return Math.log(num.doubleValue()) / Math.log(base.doubleValue());
  }

  public Map<String, List<Method>> getFunctions() {
    Map<String, List<Method>> functions = new java.util.LinkedHashMap<>();
    functions.put("ceil", List.of(Fun.toMethod(NumericFunctionsProvider::ceil)));
    functions.put("floor", List.of(Fun.toMethod(NumericFunctionsProvider::floor)));
    functions.put("abs", List.of(Fun.toMethod(NumericFunctionsProvider::abs)));
    functions.put("exp", List.of(Fun.toMethod(NumericFunctionsProvider::exp)));
    functions.put("ln", List.of(Fun.toMethod(NumericFunctionsProvider::ln)));
    functions.put("sqrt", List.of(Fun.toMethod(NumericFunctionsProvider::sqrt)));
    functions.put(
        "round",
        List.of(
            Fun.<Number>toMethod(NumericFunctionsProvider::round),
            Fun.<Number, Long>toMethod(NumericFunctionsProvider::round)));
    functions.put(
        "trunc",
        List.of(
            Fun.<Number>toMethod(NumericFunctionsProvider::trunc),
            Fun.<Number, Long>toMethod(NumericFunctionsProvider::trunc)));
    functions.put(
        "mod",
        List.of(
            Fun.<Long, Long>toMethod(NumericFunctionsProvider::mod),
            Fun.<Number, Number>toMethod(NumericFunctionsProvider::mod)));
    functions.put("power", List.of(Fun.toMethod(NumericFunctionsProvider::power)));
    functions.put(
        "random",
        List.of(
            Fun.<Long, Long>toMethod(NumericFunctionsProvider::random),
            Fun.<Double, Long>toMethod(NumericFunctionsProvider::random)));
    functions.put("log", List.of(Fun.toMethod(NumericFunctionsProvider::log)));
    return functions;
  }
}
