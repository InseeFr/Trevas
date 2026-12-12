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
}
