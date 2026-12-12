package fr.insee.vtl.coverage.tck;

import java.util.List;
import java.util.Optional;

/**
 * Packaged {@code v2.1.zip} leaves that fail for fixture / unspecified-PRNG reasons. Skip them in
 * the suite rather than weakening Trevas to match bad expected CSV or opaque random draws.
 *
 * <p>See {@code coverage/README.md} and {@code roadmap/README.md}.
 */
public final class TckKnownFixtureGaps {

  /**
   * Path fragment + human reason. First match wins; fragments must stay specific enough not to
   * swallow green siblings (e.g. Aggregate invocation ex_1).
   */
  public record Gap(String pathFragment, String reason) {}

  static final String SUM_INTEGER_VS_NUMBER =
      "TCK expects Number for sum of INTEGER; VTL keeps INTEGER (Sum ex_1, sdmx-twg/vtl#708)";

  static final String CHECK_HIERARCHY_PARTIAL_NULL_F =
      "TCK DS_r includes F/R060 under partial_null though no involved Code Item F exists in DS_1 "
          + "(contradicts check_hierarchy content.rst)";

  static final String RANDOM_PRNG_UNSPECIFIED =
      "VTL 2.1 does not specify the PRNG; TCK pins opaque reference draws";

  private static final List<Gap> GAPS =
      List.of(
          new Gap("Aggregate invocation » ex_2", SUM_INTEGER_VS_NUMBER),
          new Gap("Analytic invocation » ex_1", SUM_INTEGER_VS_NUMBER),
          new Gap("Check hierarchy", CHECK_HIERARCHY_PARTIAL_NULL_F),
          new Gap("Numeric operators » Random", RANDOM_PRNG_UNSPECIFIED));

  private TckKnownFixtureGaps() {}

  /** All registered gaps (immutable). */
  public static List<Gap> gaps() {
    return GAPS;
  }

  /** Reason if {@code displayPath} matches a known fixture gap; empty otherwise. */
  public static Optional<String> skipReason(String displayPath) {
    if (displayPath == null || displayPath.isBlank()) {
      return Optional.empty();
    }
    for (Gap gap : GAPS) {
      if (displayPath.contains(gap.pathFragment())) {
        return Optional.of(gap.reason());
      }
    }
    return Optional.empty();
  }

  public static boolean shouldSkip(String displayPath) {
    return skipReason(displayPath).isPresent();
  }
}
