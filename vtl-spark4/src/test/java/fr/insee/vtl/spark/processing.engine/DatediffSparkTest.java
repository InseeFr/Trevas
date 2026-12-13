package fr.insee.vtl.spark.processing.engine;

import static org.assertj.core.api.Assertions.assertThat;

import fr.insee.vtl.engine.VtlScriptEngine;
import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.InMemoryDataset;
import fr.insee.vtl.model.Structured;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import javax.script.ScriptContext;
import javax.script.ScriptEngine;
import javax.script.ScriptEngineManager;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.threeten.extra.Interval;

public class DatediffSparkTest {
  private SparkSession spark;
  private ScriptEngine engine;

  @BeforeEach
  public void setUp() {
    engine = new ScriptEngineManager().getEngineByExtension("vtl");
    spark = SparkSession.builder().appName("datediff").master("local").getOrCreate();
    SparkSession.setActiveSession(spark);
    engine.put(VtlScriptEngine.PROCESSING_ENGINE_NAMES, "spark4");
  }

  @AfterEach
  public void tearDown() throws IOException {
    if (spark != null) {
      spark.close();
    }
  }

  @Test
  public void datediffDateToTimePeriod() throws Exception {
    InMemoryDataset ds1 =
        new InMemoryDataset(
            List.of(
                List.of(
                    "G",
                    Instant.parse("2019-01-01T00:00:00Z"),
                    Interval.parse("2020-04-01T00:00:00Z/2020-07-01T00:00:00Z"))),
            List.of(
                new Structured.Component("Id_1", String.class, Dataset.Role.IDENTIFIER),
                new Structured.Component("Id_2", Instant.class, Dataset.Role.IDENTIFIER),
                new Structured.Component("Me_1", Interval.class, Dataset.Role.MEASURE)));
    engine.getContext().setAttribute("DS_1", ds1, ScriptContext.ENGINE_SCOPE);
    engine.eval("DS_r := DS_1[calc Me_2 := datediff(Id_2, Me_1)];");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getDataAsMap().get(0).get("Me_2")).isEqualTo(546L);
  }
}
