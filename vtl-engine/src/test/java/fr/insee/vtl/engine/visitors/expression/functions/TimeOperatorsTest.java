package fr.insee.vtl.engine.visitors.expression.functions;

import static fr.insee.vtl.model.Dataset.Role;
import static org.assertj.core.api.Assertions.assertThat;

import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.InMemoryDataset;
import fr.insee.vtl.model.Structured;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import javax.script.ScriptContext;
import javax.script.ScriptEngine;
import javax.script.ScriptEngineManager;
import javax.script.ScriptException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.threeten.extra.Interval;
import org.threeten.extra.PeriodDuration;

/** VTL 2.1 time operators: extractors, datediff/dateadd, duration ↔ days. */
public class TimeOperatorsTest {

  private ScriptEngine engine;

  @BeforeEach
  public void setUp() {
    engine = new ScriptEngineManager().getEngineByName("vtl");
  }

  @Test
  public void getmonthOnDateMeasure_tckExtractEx1() throws ScriptException {
    InMemoryDataset ds1 =
        new InMemoryDataset(
            List.of(
                List.of("G", Instant.parse("2019-01-01T00:00:00Z")),
                List.of("H", Instant.parse("2019-07-01T00:00:00Z")),
                List.of("T", Instant.parse("2020-12-31T00:00:00Z"))),
            List.of(
                new Structured.Component("Id_1", String.class, Role.IDENTIFIER),
                new Structured.Component("Me_1", Instant.class, Role.MEASURE)));
    engine.getContext().setAttribute("DS_1", ds1, ScriptContext.ENGINE_SCOPE);

    engine.eval("DS_r := DS_1[calc Me_2 := getmonth(Me_1)];");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getDataAsMap())
        .containsExactlyInAnyOrder(
            Map.of("Id_1", "G", "Me_1", Instant.parse("2019-01-01T00:00:00Z"), "Me_2", 1L),
            Map.of("Id_1", "H", "Me_1", Instant.parse("2019-07-01T00:00:00Z"), "Me_2", 7L),
            Map.of("Id_1", "T", "Me_1", Instant.parse("2020-12-31T00:00:00Z"), "Me_2", 12L));
  }

  @Test
  public void calendarExtractorsOnScalarDate() throws ScriptException {
    engine.put("d", Instant.parse("2020-12-14T00:00:00Z"));
    engine.eval("y := getyear(d);");
    engine.eval("m := getmonth(d);");
    engine.eval("dom := dayofmonth(d);");
    engine.eval("doy := dayofyear(d);");
    assertThat(engine.get("y")).isEqualTo(2020L);
    assertThat(engine.get("m")).isEqualTo(12L);
    assertThat(engine.get("dom")).isEqualTo(14L);
    assertThat(engine.get("doy")).isEqualTo(349L);
  }

  @Test
  public void datediffBetweenDates() throws ScriptException {
    engine.put("a", Instant.parse("2019-01-01T00:00:00Z"));
    engine.put("b", Instant.parse("2020-06-30T00:00:00Z"));
    engine.eval("r := datediff(a, b);");
    assertThat(engine.get("r")).isEqualTo(546L);
  }

  @Test
  public void datediffWithTimePeriodUsesLastDay() throws ScriptException {
    // 2020Q2 as [2020-04-01, 2020-07-01) -> last day 2020-06-30
    engine.put("d_from", Instant.parse("2019-01-01T00:00:00Z"));
    engine.put("d_to", Interval.parse("2020-04-01T00:00:00Z/2020-07-01T00:00:00Z"));
    engine.eval("r := datediff(d_from, d_to);");
    assertThat(engine.get("r")).isEqualTo(546L);
  }

  @Test
  public void dateaddMonths_tckEx1() throws ScriptException {
    InMemoryDataset ds1 =
        new InMemoryDataset(
            List.of(
                List.of("G", Instant.parse("2019-01-01T00:00:00Z")),
                List.of("H", Instant.parse("2019-07-01T00:00:00Z")),
                List.of("T", Instant.parse("2020-12-31T00:00:00Z"))),
            List.of(
                new Structured.Component("Id_1", String.class, Role.IDENTIFIER),
                new Structured.Component("Me_1", Instant.class, Role.MEASURE)));
    engine.getContext().setAttribute("DS_1", ds1, ScriptContext.ENGINE_SCOPE);

    engine.eval("DS_r := DS_1[calc Me_2 := dateadd(Me_1, 2, \"M\")];");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getDataAsMap())
        .containsExactlyInAnyOrder(
            Map.of(
                "Id_1",
                "G",
                "Me_1",
                Instant.parse("2019-01-01T00:00:00Z"),
                "Me_2",
                Instant.parse("2019-03-01T00:00:00Z")),
            Map.of(
                "Id_1",
                "H",
                "Me_1",
                Instant.parse("2019-07-01T00:00:00Z"),
                "Me_2",
                Instant.parse("2019-09-01T00:00:00Z")),
            Map.of(
                "Id_1",
                "T",
                "Me_1",
                Instant.parse("2020-12-31T00:00:00Z"),
                "Me_2",
                Instant.parse("2021-02-28T00:00:00Z")));
  }

  @Test
  public void dateaddSpecExamples() throws ScriptException {
    engine.put("d", Instant.parse("2020-02-10T00:00:00Z"));
    engine.eval("r1 := dateadd(d, 1, \"M\");");
    engine.eval("r2 := dateadd(d, 30, \"D\");");
    engine.eval("r3 := dateadd(d, 4, \"W\");");
    engine.eval("r4 := dateadd(d, 1, \"Y\");");
    assertThat(engine.get("r1")).isEqualTo(Instant.parse("2020-03-10T00:00:00Z"));
    assertThat(engine.get("r2")).isEqualTo(Instant.parse("2020-03-11T00:00:00Z"));
    assertThat(engine.get("r3")).isEqualTo(Instant.parse("2020-03-09T00:00:00Z"));
    assertThat(engine.get("r4")).isEqualTo(Instant.parse("2021-02-10T00:00:00Z"));
  }

  @Test
  public void daytoyearAndDaytomonth() throws ScriptException {
    engine.eval("a := daytoyear(240);");
    engine.eval("b := daytoyear(724);");
    engine.eval("c := daytomonth(240);");
    engine.eval("d := daytomonth(724);");
    assertThat(engine.get("a")).isEqualTo(PeriodDuration.parse("P240D"));
    assertThat(engine.get("b")).isEqualTo(PeriodDuration.parse("P1Y359D"));
    assertThat(engine.get("c")).isEqualTo(PeriodDuration.parse("P8M"));
    assertThat(engine.get("d")).isEqualTo(PeriodDuration.parse("P24M4D"));
  }

  @Test
  public void yeartodayAndMonthtoday() throws ScriptException {
    engine.put("yd", PeriodDuration.parse("P2Y230D"));
    engine.put("md", PeriodDuration.parse("P3M10D"));
    engine.eval("y := yeartoday(yd);");
    engine.eval("m := monthtoday(md);");
    assertThat(engine.get("y")).isEqualTo(2L * 365L + 230L);
    assertThat(engine.get("m")).isEqualTo(3L * 30L + 10L);
  }

  @Test
  public void periodIndicatorOnInterval() throws ScriptException {
    engine.put("p", Interval.parse("2020-01-01T00:00:00Z/2021-01-01T00:00:00Z"));
    engine.eval("r := period_indicator(p);");
    assertThat(engine.get("r")).isEqualTo(PeriodDuration.parse("P1Y"));
  }

  @Test
  public void castDurationIndicatorCodes() throws ScriptException {
    engine.eval("a := cast(\"A\", duration);");
    engine.eval("q := cast(\"Q\", duration);");
    assertThat(engine.get("a")).isEqualTo(PeriodDuration.parse("P1Y"));
    assertThat(engine.get("q")).isEqualTo(PeriodDuration.parse("P3M"));
  }

  @Test
  public void castSdmxQuarterToTimePeriod() throws ScriptException {
    engine.eval("p := cast(\"2020Q2\", time_period);");
    assertThat(engine.get("p"))
        .isEqualTo(Interval.parse("2020-04-01T00:00:00Z/2020-07-01T00:00:00Z"));
  }
}
