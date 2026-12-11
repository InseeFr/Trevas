package fr.insee.vtl.spark.processing.engine;

import static org.assertj.core.api.Assertions.assertThat;

import fr.insee.vtl.engine.VtlScriptEngine;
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
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.threeten.extra.Interval;
import org.threeten.extra.PeriodDuration;

/**
 * Spark boundary for temporal values: {@code sql.Date}/{@code LocalDate} -> {@code Instant}, SDMX
 * strings -> {@code Interval}, and typed {@code PeriodDuration} through calc (#105 / #432).
 */
public class TimeCalcTest {

  private SparkSession spark;
  private ScriptEngine engine;

  @BeforeEach
  public void setUp() {
    engine = new ScriptEngineManager().getEngineByExtension("vtl");
    spark = SparkSession.builder().appName("time-calc-test").master("local").getOrCreate();
    SparkSession.setActiveSession(spark);
    engine.put(VtlScriptEngine.PROCESSING_ENGINE_NAMES, "spark");
  }

  @AfterEach
  public void tearDown() {
    if (spark != null) {
      spark.close();
    }
  }

  @Test
  public void getmonthOnDateMeasure_throughSparkUdf() throws ScriptException {
    InMemoryDataset ds1 =
        new InMemoryDataset(
            List.of(
                List.of("G", Instant.parse("2019-01-01T00:00:00Z")),
                List.of("H", Instant.parse("2019-07-01T00:00:00Z")),
                List.of("T", Instant.parse("2020-12-31T00:00:00Z"))),
            List.of(
                new Structured.Component("Id_1", String.class, Dataset.Role.IDENTIFIER),
                new Structured.Component("Me_1", Instant.class, Dataset.Role.MEASURE)));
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
  public void daytoyearKeepsPeriodDurationType() throws ScriptException {
    InMemoryDataset ds1 =
        new InMemoryDataset(
            List.of(List.of("A", 240L), List.of("B", 724L)),
            List.of(
                new Structured.Component("Id_1", String.class, Dataset.Role.IDENTIFIER),
                new Structured.Component("Me_1", Long.class, Dataset.Role.MEASURE)));
    engine.getContext().setAttribute("DS_1", ds1, ScriptContext.ENGINE_SCOPE);

    engine.eval("DS_r := DS_1[calc Me_2 := daytoyear(Me_1)];");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getDataStructure().get("Me_2").getType()).isEqualTo(PeriodDuration.class);
    assertThat(result.getDataAsMap())
        .containsExactlyInAnyOrder(
            Map.of("Id_1", "A", "Me_1", 240L, "Me_2", PeriodDuration.parse("P240D")),
            Map.of("Id_1", "B", "Me_1", 724L, "Me_2", PeriodDuration.parse("P1Y359D")));
  }

  @Test
  public void castSdmxQuarterThenPeriodIndicator() throws ScriptException {
    engine.eval("p := cast(\"2020Q2\", time_period);");
    assertThat(engine.get("p"))
        .isEqualTo(Interval.parse("2020-04-01T00:00:00Z/2020-07-01T00:00:00Z"));
    engine.eval("ind := period_indicator(p);");
    assertThat(engine.get("ind"))
        .isEqualTo(
            PeriodDuration.between(
                Instant.parse("2020-04-01T00:00:00Z"), Instant.parse("2020-07-01T00:00:00Z")));
  }
}
