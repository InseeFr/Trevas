package fr.insee.vtl.engine.utils;

/**
 * Helpers for IEEE floating values in VTL number results.
 *
 * <p>Trevas follows the BdI TCK practice: {@code NaN} / ±{@code Infinity} are not first-class VTL
 * scalars — they are mapped to {@code null} so scripts can react with {@code isnull}.
 */
public final class FiniteDoubles {

  private FiniteDoubles() {}

  /** {@code null} when {@code value} is NaN or infinite; otherwise the value. */
  public static Double orNull(double value) {
    return Double.isFinite(value) ? value : null;
  }
}
