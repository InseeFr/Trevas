package fr.insee.vtl.coverage.tck;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TckKnownFixtureGapsTest {

  @ParameterizedTest
  @ValueSource(
      strings = {
        "Aggregate and Analytic operators » Aggregate invocation » ex_2 » ex_2",
        "Aggregate and Analytic operators » Analytic invocation » ex_1 » ex_1",
        "Data validation operators » Check hierarchy » ex_1 » ex_1",
        "Numeric operators » Random » ex_1 » ex_1",
        "Numeric operators » Random » ex_2 » ex_2"
      })
  void skipsKnownFixtureLeaves(String path) {
    assertThat(TckKnownFixtureGaps.shouldSkip(path)).isTrue();
    assertThat(TckKnownFixtureGaps.skipReason(path)).isPresent();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "Aggregate and Analytic operators » Aggregate invocation » ex_1 » ex_1",
        "Aggregate and Analytic operators » Aggregate invocation » ex_3 » ex_3",
        "Data validation operators » Check » ex_1 » ex_1",
        "Numeric operators » Rounding » ex_2 » ex_2",
        "Hierarchical aggregation » Hierarchical roll-up » ex_1 » ex_1"
      })
  void doesNotSkipGreenSiblings(String path) {
    assertThat(TckKnownFixtureGaps.shouldSkip(path)).isFalse();
  }

  @Test
  void registryHasFourGapsCoveringFiveLeaves() {
    assertThat(TckKnownFixtureGaps.gaps()).hasSize(4);
  }
}
