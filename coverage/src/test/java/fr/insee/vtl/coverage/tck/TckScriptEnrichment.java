package fr.insee.vtl.coverage.tck;

/**
 * TCK zip generation only packs each {@code ex_N.vtl}; shared rulesets from the RM {@code
 * examples/intro.rst} are omitted. Prepend them here when the script clearly needs them.
 */
public final class TckScriptEnrichment {

  /**
   * Hierarchical roll-up RM intro ruleset ({@code valuedomain rule VD_1}), shared by ex_1–3.
   *
   * @see <a
   *     href="https://github.com/sdmx-twg/vtl/blob/master/v2.1/docs/reference_manual/operators/Hierarchical%20aggregation/Hierarchical%20roll-up/examples/intro.rst">RM
   *     intro</a>
   */
  static final String HIERARCHICAL_ROLLUP_HR_1 =
      """
      define hierarchical ruleset HR_1 (valuedomain rule VD_1) is
          A = J + K + L;
          B = M + N + O;
          C = P + Q;
          D = R + S;
          E = T + U + V;
          F = Y + W + Z;
          G = B + C;
          H = D + E;
          I = D + G
      end hierarchical ruleset;
      """;

  private TckScriptEnrichment() {}

  public static String enrich(String displayPath, String script) {
    if (script == null || script.isBlank()) {
      return script;
    }
    if (needsHierarchicalRollupHr1(displayPath, script)) {
      return HIERARCHICAL_ROLLUP_HR_1 + script;
    }
    return script;
  }

  private static boolean needsHierarchicalRollupHr1(String displayPath, String script) {
    if (displayPath == null || !displayPath.contains("Hierarchical roll-up")) {
      return false;
    }
    if (!script.contains("HR_1")) {
      return false;
    }
    return !script.contains("define hierarchical ruleset");
  }
}
