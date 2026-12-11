package fr.insee.vtl.spark.processing.engine;

import static org.assertj.core.api.Assertions.assertThat;

import fr.insee.vtl.engine.VtlScriptEngine;
import fr.insee.vtl.engine.utils.DefaultMeasureNames;
import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.InMemoryDataset;
import java.util.HashMap;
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

public class SetOperatorsTest {

  private SparkSession spark;
  private ScriptEngine engine;

  @BeforeEach
  public void setUp() {
    engine = new ScriptEngineManager().getEngineByExtension("vtl");
    spark = SparkSession.builder().appName("set-ops-test").master("local").getOrCreate();
    SparkSession.setActiveSession(spark);
    engine.put(VtlScriptEngine.PROCESSING_ENGINE_NAMES, "spark4");
  }

  @AfterEach
  public void tearDown() throws Exception {
    if (spark != null) {
      spark.close();
    }
  }

  private static InMemoryDataset ds(List<Map<String, Object>> rows) {
    return new InMemoryDataset(
        rows,
        Map.of(
            "Id_1",
            String.class,
            "Id_2",
            String.class,
            "Id_3",
            String.class,
            "Id_4",
            String.class,
            "Me_1",
            Long.class),
        Map.of(
            "Id_1",
            Dataset.Role.IDENTIFIER,
            "Id_2",
            Dataset.Role.IDENTIFIER,
            "Id_3",
            Dataset.Role.IDENTIFIER,
            "Id_4",
            Dataset.Role.IDENTIFIER,
            "Me_1",
            Dataset.Role.MEASURE));
  }

  @Test
  public void testIntersectSetDiffSymDiffAndExistsIn() throws ScriptException {
    InMemoryDataset ds1 =
        ds(
            List.of(
                Map.of("Id_1", "2012", "Id_2", "B", "Id_3", "Total", "Id_4", "Total", "Me_1", 1L),
                Map.of("Id_1", "2012", "Id_2", "G", "Id_3", "Total", "Id_4", "Total", "Me_1", 2L),
                Map.of("Id_1", "2012", "Id_2", "F", "Id_3", "Total", "Id_4", "Total", "Me_1", 3L)));
    InMemoryDataset ds2 =
        ds(
            List.of(
                Map.of("Id_1", "2011", "Id_2", "B", "Id_3", "Total", "Id_4", "Total", "Me_1", 10L),
                Map.of("Id_1", "2012", "Id_2", "G", "Id_3", "Total", "Id_4", "Total", "Me_1", 2L),
                Map.of(
                    "Id_1", "2012", "Id_2", "M", "Id_3", "Total", "Id_4", "Total", "Me_1", 40L)));

    ScriptContext context = engine.getContext();
    context.setAttribute("DS_1", ds1, ScriptContext.ENGINE_SCOPE);
    context.setAttribute("DS_2", ds2, ScriptContext.ENGINE_SCOPE);

    engine.eval("inter := intersect(DS_1, DS_2);");
    assertThat(((Dataset) engine.getContext().getAttribute("inter")).getDataAsMap())
        .containsExactly(
            Map.of("Id_1", "2012", "Id_2", "G", "Id_3", "Total", "Id_4", "Total", "Me_1", 2L));

    engine.eval("ds_diff := setdiff(DS_1, DS_2);");
    assertThat(((Dataset) engine.getContext().getAttribute("ds_diff")).getDataAsMap())
        .containsExactlyInAnyOrder(
            Map.of("Id_1", "2012", "Id_2", "B", "Id_3", "Total", "Id_4", "Total", "Me_1", 1L),
            Map.of("Id_1", "2012", "Id_2", "F", "Id_3", "Total", "Id_4", "Total", "Me_1", 3L));

    engine.eval("ds_sym := symdiff(DS_1, DS_2);");
    assertThat(((Dataset) engine.getContext().getAttribute("ds_sym")).getDataAsMap())
        .containsExactlyInAnyOrder(
            Map.of("Id_1", "2012", "Id_2", "B", "Id_3", "Total", "Id_4", "Total", "Me_1", 1L),
            Map.of("Id_1", "2012", "Id_2", "F", "Id_3", "Total", "Id_4", "Total", "Me_1", 3L),
            Map.of("Id_1", "2011", "Id_2", "B", "Id_3", "Total", "Id_4", "Total", "Me_1", 10L),
            Map.of("Id_1", "2012", "Id_2", "M", "Id_3", "Total", "Id_4", "Total", "Me_1", 40L));

    engine.eval("ds_ex := exists_in(DS_1, DS_2, true);");
    Map<String, Object> expected = new HashMap<>();
    expected.put("Id_1", "2012");
    expected.put("Id_2", "G");
    expected.put("Id_3", "Total");
    expected.put("Id_4", "Total");
    expected.put(DefaultMeasureNames.BOOL_VAR, true);
    assertThat(((Dataset) engine.getContext().getAttribute("ds_ex")).getDataAsMap())
        .containsExactly(expected);
  }
}
