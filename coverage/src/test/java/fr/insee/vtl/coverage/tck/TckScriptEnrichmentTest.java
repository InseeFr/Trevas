package fr.insee.vtl.coverage.tck;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class TckScriptEnrichmentTest {

  @Test
  void prependsHr1ForHierarchicalRollupWhenMissing() {
    String path = "Hierarchical aggregation » Hierarchical roll-up » ex_1 » ex_1";
    String script = "DS_r := hierarchy ( DS_1, HR_1 rule Id_2 non_null );";
    String enriched = TckScriptEnrichment.enrich(path, script);
    assertThat(enriched).startsWith("define hierarchical ruleset HR_1");
    assertThat(enriched).endsWith(script);
  }

  @Test
  void leavesScriptAloneWhenRulesetAlreadyDefined() {
    String path = "Hierarchical aggregation » Hierarchical roll-up » ex_1 » ex_1";
    String script =
        TckScriptEnrichment.HIERARCHICAL_ROLLUP_HR_1
            + "DS_r := hierarchy ( DS_1, HR_1 rule Id_2 non_null );";
    assertThat(TckScriptEnrichment.enrich(path, script)).isEqualTo(script);
  }

  @Test
  void ignoresOtherOperators() {
    String script = "DS_r := DS_1 [ unpivot Id_2, Me_1 ];";
    assertThat(TckScriptEnrichment.enrich("Clause operators » Unpivoting » ex_1", script))
        .isEqualTo(script);
  }

  @Test
  void injectsMissingR050ForCheckHierarchyZipOmission() {
    String path = "Data validation operators » Check hierarchy » ex_1 » ex_1";
    String script =
        """
        DS_r := check_hierarchy ( DS_1, HR_1 rule Id_2 partial_null all );define hierarchical ruleset HR_1 ( valuedomain rule VD_1 ) is
            R010 : A = J + K + L errorlevel 5
            ; R020 : B = M + N + O errorlevel 5
            ; R030 : C = P + Q errorcode "XX" errorlevel 5
            ; R040 : D = R + S errorlevel 1
            ; R060 : F = Y + W + Z errorlevel 7
            ; R070 : G = B + C
        end hierarchical ruleset;
        """;
    String enriched = TckScriptEnrichment.enrich(path, script);
    assertThat(enriched).contains("R050 : E = T + U + V errorlevel 0");
    assertThat(enriched.indexOf("R050")).isLessThan(enriched.indexOf("R060"));
  }

  @Test
  void leavesCheckHierarchyAloneWhenR050Present() {
    String path = "Data validation operators » Check hierarchy » ex_1 » ex_1";
    String script =
        "define hierarchical ruleset HR_1 (valuedomain rule VD_1) is R050 : E = T; end hierarchical ruleset;";
    assertThat(TckScriptEnrichment.enrich(path, script)).isEqualTo(script);
  }

  @Test
  void rewritesElementOfValueDomainToRmList() {
    String path = "Comparison operators » Element of » ex_3 » ex_3";
    String script = "DS_r := DS_1#Id_2 in myGeoValueDomain;";
    String enriched = TckScriptEnrichment.enrich(path, script);
    assertThat(enriched).contains(TckScriptEnrichment.ELEMENT_OF_MY_GEO_LIST);
    assertThat(enriched).doesNotContain("myGeoValueDomain");
  }
}
