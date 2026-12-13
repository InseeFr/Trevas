package fr.insee.vtl.coverage.tck;

/**
 * TCK zip generation only packs each {@code ex_N.vtl}; shared rulesets from the RM {@code
 * examples/intro.rst} are omitted or truncated. Patch them here when the script clearly needs them.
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

  /**
   * Check hierarchy RM intro includes {@code R050}; the packaged {@code v2.1.zip} {@code
   * transformation.vtl} skips it while {@code DS_r.csv} still expects the E/R050 row.
   *
   * @see <a
   *     href="https://github.com/sdmx-twg/vtl/blob/master/v2.1/docs/reference_manual/operators/Data%20validation%20operators/Check%20hierarchy/examples/intro.rst">RM
   *     intro</a>
   */
  static final String CHECK_HIERARCHY_MISSING_R050 = "; R050 : E = T + U + V errorlevel 0\n    ";

  private TckScriptEnrichment() {}

  /**
   * Element of RM intro value domain ({@code myGeoValueDomain}); the zip only ships {@code in
   * myGeoValueDomain} without binding the enumerated set.
   */
  static final String ELEMENT_OF_MY_GEO_LIST =
      "{ \"AF\", \"BS\", \"FJ\", \"GA\", \"KH\", \"MO\", \"PK\", \"QA\", \"UG\" }";

  public static String enrich(String displayPath, String script) {
    if (script == null || script.isBlank()) {
      return script;
    }
    if (needsHierarchicalRollupHr1(displayPath, script)) {
      return HIERARCHICAL_ROLLUP_HR_1 + script;
    }
    if (needsCheckHierarchyR050(displayPath, script)) {
      return injectCheckHierarchyR050(script);
    }
    if (needsElementOfMyGeo(displayPath, script)) {
      return script.replace("myGeoValueDomain", ELEMENT_OF_MY_GEO_LIST);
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

  private static boolean needsCheckHierarchyR050(String displayPath, String script) {
    if (displayPath == null || !displayPath.contains("Check hierarchy")) {
      return false;
    }
    if (script.contains("R050")) {
      return false;
    }
    return script.contains("define hierarchical ruleset") && script.contains("R040");
  }

  private static boolean needsElementOfMyGeo(String displayPath, String script) {
    if (displayPath == null || !displayPath.contains("Element of")) {
      return false;
    }
    return script.contains("myGeoValueDomain") && !script.contains("{");
  }

  /** Insert RM {@code R050} after {@code R040} (zip omits the rule). */
  private static String injectCheckHierarchyR050(String script) {
    // Packaged script: "... R040 : D = R + S errorlevel 1\n    ; R060 : ..."
    String marker = "R040 : D = R + S errorlevel 1\n    ";
    int at = script.indexOf(marker);
    if (at < 0) {
      return script;
    }
    int insertAt = at + marker.length();
    return script.substring(0, insertAt)
        + CHECK_HIERARCHY_MISSING_R050
        + script.substring(insertAt);
  }
}
