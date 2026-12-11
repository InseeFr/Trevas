package fr.insee.vtl.engine.utils;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class FiniteDoublesTest {

  @Test
  void mapsNonFiniteToNull() {
    assertThat(FiniteDoubles.orNull(1.5)).isEqualTo(1.5);
    assertThat(FiniteDoubles.orNull(Double.NaN)).isNull();
    assertThat(FiniteDoubles.orNull(Double.POSITIVE_INFINITY)).isNull();
    assertThat(FiniteDoubles.orNull(Double.NEGATIVE_INFINITY)).isNull();
  }
}
