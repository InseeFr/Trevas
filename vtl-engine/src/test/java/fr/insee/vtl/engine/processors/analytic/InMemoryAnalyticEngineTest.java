package fr.insee.vtl.engine.processors.analytic;

import static fr.insee.vtl.model.Dataset.Role;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.InMemoryDataset;
import java.util.List;
import java.util.Map;
import javax.script.ScriptContext;
import javax.script.ScriptEngine;
import javax.script.ScriptEngineManager;
import javax.script.ScriptException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * In-memory PE analytics. VTL prep stays in {@code AnalyticExecutor}; these tests exercise the
 * memory engine end-to-end.
 */
public class InMemoryAnalyticEngineTest {

  private ScriptEngine engine;
  private InMemoryDataset ds2;

  @BeforeEach
  public void setUp() {
    engine = new ScriptEngineManager().getEngineByName("vtl");
    ds2 =
        new InMemoryDataset(
            List.of(
                Map.of("Id_1", "A", "Id_2", "XX", "Year", 1993L, "Me_1", 3L, "Me_2", 1D),
                Map.of("Id_1", "A", "Id_2", "XX", "Year", 1994L, "Me_1", 4L, "Me_2", 9D),
                Map.of("Id_1", "A", "Id_2", "XX", "Year", 1995L, "Me_1", 7L, "Me_2", 5D),
                Map.of("Id_1", "A", "Id_2", "XX", "Year", 1996L, "Me_1", 6L, "Me_2", 8D),
                Map.of("Id_1", "A", "Id_2", "YY", "Year", 1993L, "Me_1", 9L, "Me_2", 3D),
                Map.of("Id_1", "A", "Id_2", "YY", "Year", 1994L, "Me_1", 5L, "Me_2", 4D),
                Map.of("Id_1", "A", "Id_2", "YY", "Year", 1995L, "Me_1", 10L, "Me_2", 2D),
                Map.of("Id_1", "A", "Id_2", "YY", "Year", 1996L, "Me_1", 2L, "Me_2", 7D)),
            Map.of(
                "Id_1",
                String.class,
                "Id_2",
                String.class,
                "Year",
                Long.class,
                "Me_1",
                Long.class,
                "Me_2",
                Double.class),
            Map.of(
                "Id_1",
                Role.IDENTIFIER,
                "Id_2",
                Role.IDENTIFIER,
                "Year",
                Role.IDENTIFIER,
                "Me_1",
                Role.MEASURE,
                "Me_2",
                Role.MEASURE));
  }

  @Test
  public void lagWithPartitionAndOrder() throws ScriptException {
    engine.getContext().setAttribute("ds2", ds2, ScriptContext.ENGINE_SCOPE);
    engine.eval(
        "res := ds2 [ calc lag_Me_1 := lag ( Me_1 , 1 over ( partition by Id_1 , Id_2 order by Year ) ) ];");
    Dataset res = (Dataset) engine.getContext().getAttribute("res");
    assertThat(res.getDataAsMap())
        .containsExactly(
            map("A", "XX", 1993L, 3L, 1D, null),
            map("A", "XX", 1994L, 4L, 9D, 3L),
            map("A", "XX", 1995L, 7L, 5D, 4L),
            map("A", "XX", 1996L, 6L, 8D, 7L),
            map("A", "YY", 1993L, 9L, 3D, null),
            map("A", "YY", 1994L, 5L, 4D, 9L),
            map("A", "YY", 1995L, 10L, 2D, 5L),
            map("A", "YY", 1996L, 2L, 7D, 10L));
  }

  @Test
  public void firstValueWithPartition() throws ScriptException {
    engine.getContext().setAttribute("ds2", ds2, ScriptContext.ENGINE_SCOPE);
    engine.eval("res := first_value ( ds2 over ( partition by Id_1, Id_2) );");
    Dataset res = (Dataset) engine.getContext().getAttribute("res");
    assertThat(res.getDataAsMap())
        .containsExactly(
            Map.of("Id_1", "A", "Id_2", "XX", "Year", 1993L, "Me_1", 3L, "Me_2", 1.0D),
            Map.of("Id_1", "A", "Id_2", "XX", "Year", 1994L, "Me_1", 3L, "Me_2", 1.0D),
            Map.of("Id_1", "A", "Id_2", "XX", "Year", 1995L, "Me_1", 3L, "Me_2", 1.0D),
            Map.of("Id_1", "A", "Id_2", "XX", "Year", 1996L, "Me_1", 3L, "Me_2", 1.0D),
            Map.of("Id_1", "A", "Id_2", "YY", "Year", 1993L, "Me_1", 9L, "Me_2", 3.0D),
            Map.of("Id_1", "A", "Id_2", "YY", "Year", 1994L, "Me_1", 9L, "Me_2", 3.0D),
            Map.of("Id_1", "A", "Id_2", "YY", "Year", 1995L, "Me_1", 9L, "Me_2", 3.0D),
            Map.of("Id_1", "A", "Id_2", "YY", "Year", 1996L, "Me_1", 9L, "Me_2", 3.0D));
  }

  @Test
  public void rankWithPartitionAndOrder() throws ScriptException {
    engine.getContext().setAttribute("ds2", ds2, ScriptContext.ENGINE_SCOPE);
    engine.eval(
        "res := ds2 [calc rank_col := rank ( over ( partition by Id_1, Id_2 order by Year) )];");
    Dataset res = (Dataset) engine.getContext().getAttribute("res");
    assertThat(res.getDataAsMap())
        .containsExactly(
            Map.of(
                "Id_1", "A", "Id_2", "XX", "Year", 1993L, "Me_1", 3L, "Me_2", 1.0D, "rank_col", 1L),
            Map.of(
                "Id_1", "A", "Id_2", "XX", "Year", 1994L, "Me_1", 4L, "Me_2", 9.0D, "rank_col", 2L),
            Map.of(
                "Id_1", "A", "Id_2", "XX", "Year", 1995L, "Me_1", 7L, "Me_2", 5.0D, "rank_col", 3L),
            Map.of(
                "Id_1", "A", "Id_2", "XX", "Year", 1996L, "Me_1", 6L, "Me_2", 8.0D, "rank_col", 4L),
            Map.of(
                "Id_1", "A", "Id_2", "YY", "Year", 1993L, "Me_1", 9L, "Me_2", 3.0D, "rank_col", 1L),
            Map.of(
                "Id_1", "A", "Id_2", "YY", "Year", 1994L, "Me_1", 5L, "Me_2", 4.0D, "rank_col", 2L),
            Map.of(
                "Id_1",
                "A",
                "Id_2",
                "YY",
                "Year",
                1995L,
                "Me_1",
                10L,
                "Me_2",
                2.0D,
                "rank_col",
                3L),
            Map.of(
                "Id_1",
                "A",
                "Id_2",
                "YY",
                "Year",
                1996L,
                "Me_1",
                2L,
                "Me_2",
                7.0D,
                "rank_col",
                4L));
  }

  @Test
  public void ratioToReportWithPartition() throws ScriptException {
    engine.getContext().setAttribute("ds2", ds2, ScriptContext.ENGINE_SCOPE);
    engine.eval(
        "res := ds2 [ calc ratio_Me_1 := ratio_to_report ( Me_1 over ( partition by Id_1, Id_2 ) )];");
    Dataset res = (Dataset) engine.getContext().getAttribute("res");
    List<Map<String, Object>> rows = res.getDataAsMap();
    // XX: 3+4+7+6 = 20 -> 0.15, 0.2, 0.35, 0.3
    assertThat((Double) rows.get(0).get("ratio_Me_1")).isCloseTo(0.15, within(1e-9));
    assertThat((Double) rows.get(1).get("ratio_Me_1")).isCloseTo(0.20, within(1e-9));
    assertThat((Double) rows.get(2).get("ratio_Me_1")).isCloseTo(0.35, within(1e-9));
    assertThat((Double) rows.get(3).get("ratio_Me_1")).isCloseTo(0.30, within(1e-9));
  }

  @Test
  public void firstValueWithDataPointsFrame() throws ScriptException {
    engine.getContext().setAttribute("ds2", ds2, ScriptContext.ENGINE_SCOPE);
    engine.eval(
        "res := first_value ( ds2 over ( partition by Id_1 order by Id_2 data points between 2 preceding and 2 following) );");
    Dataset res = (Dataset) engine.getContext().getAttribute("res");
    assertThat(res.getDataAsMap())
        .containsExactly(
            Map.of("Id_1", "A", "Id_2", "XX", "Year", 1993L, "Me_1", 3L, "Me_2", 1.0D),
            Map.of("Id_1", "A", "Id_2", "XX", "Year", 1994L, "Me_1", 3L, "Me_2", 1.0D),
            Map.of("Id_1", "A", "Id_2", "XX", "Year", 1995L, "Me_1", 3L, "Me_2", 1.0D),
            Map.of("Id_1", "A", "Id_2", "XX", "Year", 1996L, "Me_1", 4L, "Me_2", 9.0D),
            Map.of("Id_1", "A", "Id_2", "YY", "Year", 1993L, "Me_1", 7L, "Me_2", 5.0D),
            Map.of("Id_1", "A", "Id_2", "YY", "Year", 1994L, "Me_1", 6L, "Me_2", 8.0D),
            Map.of("Id_1", "A", "Id_2", "YY", "Year", 1995L, "Me_1", 9L, "Me_2", 3.0D),
            Map.of("Id_1", "A", "Id_2", "YY", "Year", 1996L, "Me_1", 5L, "Me_2", 4.0D));
  }

  private static Map<String, Object> map(
      String id1, String id2, Long year, Long me1, Double me2, Long lag) {
    java.util.HashMap<String, Object> m = new java.util.HashMap<>();
    m.put("Id_1", id1);
    m.put("Id_2", id2);
    m.put("Year", year);
    m.put("Me_1", me1);
    m.put("Me_2", me2);
    m.put("lag_Me_1", lag);
    return m;
  }
}
