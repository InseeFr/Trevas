package fr.insee.vtl.model.time;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.threeten.extra.Interval;

class SdmxTimePeriodsTest {

  @Test
  void parsesQuarterCode() {
    assertThat(SdmxTimePeriods.parse("2020Q2"))
        .isEqualTo(
            Interval.of(
                Instant.parse("2020-04-01T00:00:00Z"), Instant.parse("2020-07-01T00:00:00Z")));
  }

  @Test
  void parsesYearSemesterMonthAndIsoMonth() {
    assertThat(SdmxTimePeriods.parse("2020"))
        .isEqualTo(
            Interval.of(
                Instant.parse("2020-01-01T00:00:00Z"), Instant.parse("2021-01-01T00:00:00Z")));
    assertThat(SdmxTimePeriods.parse("2020S1"))
        .isEqualTo(
            Interval.of(
                Instant.parse("2020-01-01T00:00:00Z"), Instant.parse("2020-07-01T00:00:00Z")));
    assertThat(SdmxTimePeriods.parse("2020M01"))
        .isEqualTo(
            Interval.of(
                Instant.parse("2020-01-01T00:00:00Z"), Instant.parse("2020-02-01T00:00:00Z")));
    assertThat(SdmxTimePeriods.parse("2020-04"))
        .isEqualTo(
            Interval.of(
                Instant.parse("2020-04-01T00:00:00Z"), Instant.parse("2020-05-01T00:00:00Z")));
  }

  @Test
  void parsesIsoIntervalUnchanged() {
    Interval iso = Interval.parse("2020-04-01T00:00:00Z/2020-07-01T00:00:00Z");
    assertThat(SdmxTimePeriods.parse(iso.toString())).isEqualTo(iso);
  }

  @Test
  void tryParseReturnsNullOnGarbage() {
    assertThat(SdmxTimePeriods.tryParse("not-a-period")).isNull();
  }

  @Test
  void parseRejectsEmpty() {
    assertThatThrownBy(() -> SdmxTimePeriods.parse("  "))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
