package fr.insee.vtl.engine.semantics.join;

import static fr.insee.vtl.model.Dataset.Role;
import static org.assertj.core.api.Assertions.assertThat;

import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.InMemoryDataset;
import fr.insee.vtl.model.Structured;
import java.util.Arrays;
import java.util.List;
import javax.script.ScriptContext;
import javax.script.ScriptEngine;
import javax.script.ScriptEngineManager;
import javax.script.ScriptException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** VTL Reference Manual join-body examples (#234) and join aggr group except. */
public class JoinBodyTest {

  private final InMemoryDataset ds1 =
      new InMemoryDataset(
          List.of(
              List.of(1L, "A", "A", "B"), List.of(1L, "B", "C", "D"), List.of(2L, "A", "E", "F")),
          List.of(
              new Structured.Component("Id_1", Long.class, Role.IDENTIFIER),
              new Structured.Component("Id_2", String.class, Role.IDENTIFIER),
              new Structured.Component("Me_1", String.class, Role.MEASURE),
              new Structured.Component("Me_2", String.class, Role.MEASURE)));

  private final InMemoryDataset ds2 =
      new InMemoryDataset(
          List.of(
              List.of(1L, "A", "B", "Q"), List.of(1L, "B", "S", "T"), List.of(3L, "A", "Z", "M")),
          List.of(
              new Structured.Component("Id_1", Long.class, Role.IDENTIFIER),
              new Structured.Component("Id_2", String.class, Role.IDENTIFIER),
              new Structured.Component("Me_1A", String.class, Role.MEASURE),
              new Structured.Component("Me_2", String.class, Role.MEASURE)));

  private final InMemoryDataset ds3 =
      new InMemoryDataset(
          List.of(
              List.of(1L, "A", "B", "Q"), List.of(1L, "B", "S", "T"), List.of(3L, "A", "Z", "M")),
          List.of(
              new Structured.Component("Id_1", Long.class, Role.IDENTIFIER),
              new Structured.Component("Id_2", String.class, Role.IDENTIFIER),
              new Structured.Component("Me_1", String.class, Role.MEASURE),
              new Structured.Component("Me_2", String.class, Role.MEASURE)));

  private ScriptEngine engine;

  @BeforeEach
  public void setUp() {
    engine = new ScriptEngineManager().getEngineByName("vtl");
    ScriptContext context = engine.getContext();
    context.setAttribute("DS_1", ds1, ScriptContext.ENGINE_SCOPE);
    context.setAttribute("DS_2", ds2, ScriptContext.ENGINE_SCOPE);
    context.setAttribute("DS_3", ds3, ScriptContext.ENGINE_SCOPE);
  }

  @Test
  public void innerJoinKeep_example1() throws ScriptException {
    engine.eval("DS_r := inner_join (DS_1 as d1, DS_2 as d2 keep Me_1, d2#Me_2, Me_1A );");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getColumnNames()).containsExactly("Id_1", "Id_2", "Me_1", "Me_2", "Me_1A");
    assertThat(result.getDataAsList())
        .containsExactlyInAnyOrder(
            Arrays.asList(1L, "A", "A", "Q", "B"), Arrays.asList(1L, "B", "C", "T", "S"));
  }

  @Test
  public void leftJoinKeep_example2() throws ScriptException {
    engine.eval("DS_r := left_join ( DS_1 as d1, DS_2 as d2 keep Me_1, d2#Me_2, Me_1A );");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getColumnNames()).containsExactly("Id_1", "Id_2", "Me_1", "Me_2", "Me_1A");
    assertThat(result.getDataAsList())
        .containsExactlyInAnyOrder(
            Arrays.asList(1L, "A", "A", "Q", "B"),
            Arrays.asList(1L, "B", "C", "T", "S"),
            Arrays.asList(2L, "A", "E", null, null));
  }

  @Test
  public void fullJoinKeep_example3() throws ScriptException {
    engine.eval("DS_r := full_join ( DS_1 as d1, DS_2 as d2 keep Me_1, d2#Me_2, Me_1A );");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getColumnNames()).containsExactly("Id_1", "Id_2", "Me_1", "Me_2", "Me_1A");
    assertThat(result.getDataAsList())
        .containsExactlyInAnyOrder(
            Arrays.asList(1L, "A", "A", "Q", "B"),
            Arrays.asList(1L, "B", "C", "T", "S"),
            Arrays.asList(2L, "A", "E", null, null),
            Arrays.asList(3L, "A", null, "M", "Z"));
  }

  @Test
  public void crossJoinRename_example4() throws ScriptException {
    engine.eval(
        "DS_r := cross_join (DS_1 as d1, DS_2 as d2 rename d1#Id_1 to Id_11, d1#Id_2 to Id_12,"
            + " d2#Id_1 to Id_21, d2#Id_2 to Id_22, d1#Me_2 to Me12 );");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getColumnNames())
        .containsExactly("Id_11", "Id_12", "Id_21", "Id_22", "Me_1", "Me12", "Me_1A", "Me_2");
    assertThat(result.getDataAsList())
        .containsExactlyInAnyOrder(
            Arrays.asList(1L, "A", 1L, "A", "A", "B", "B", "Q"),
            Arrays.asList(1L, "A", 1L, "B", "A", "B", "S", "T"),
            Arrays.asList(1L, "A", 3L, "A", "A", "B", "Z", "M"),
            Arrays.asList(1L, "B", 1L, "A", "C", "D", "B", "Q"),
            Arrays.asList(1L, "B", 1L, "B", "C", "D", "S", "T"),
            Arrays.asList(1L, "B", 3L, "A", "C", "D", "Z", "M"),
            Arrays.asList(2L, "A", 1L, "A", "E", "F", "B", "Q"),
            Arrays.asList(2L, "A", 1L, "B", "E", "F", "S", "T"),
            Arrays.asList(2L, "A", 3L, "A", "E", "F", "Z", "M"));
  }

  @Test
  public void innerJoinFilterCalcDrop_example5() throws ScriptException {
    engine.eval(
        "DS_r := inner_join (DS_1 as d1, DS_2 as d2 filter Me_1 = \"A\" calc Me_4 := Me_1 || Me_1A"
            + " drop d1#Me_2);");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getColumnNames())
        .containsExactlyInAnyOrder("Id_1", "Id_2", "Me_1", "Me_1A", "Me_2", "Me_4");
    assertThat(result.getDataAsList()).containsExactly(Arrays.asList(1L, "A", "A", "B", "Q", "AB"));
  }

  @Test
  public void innerJoinApply_example7() throws ScriptException {
    engine.eval("DS_r := inner_join (DS_1 as d1, DS_3 as d2 apply d1 || d2);");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getColumnNames()).containsExactly("Id_1", "Id_2", "Me_1", "Me_2");
    assertThat(result.getDataAsList())
        .containsExactlyInAnyOrder(
            Arrays.asList(1L, "A", "AB", "BQ"), Arrays.asList(1L, "B", "CS", "DT"));
  }

  @Test
  public void innerJoinAggrGroupExcept() throws ScriptException {
    InMemoryDataset left =
        new InMemoryDataset(
            List.of(
                List.of("a", 1L, 10L),
                List.of("a", 2L, 20L),
                List.of("b", 1L, 30L),
                List.of("b", 2L, 40L)),
            List.of(
                new Structured.Component("Id_1", String.class, Role.IDENTIFIER),
                new Structured.Component("Id_2", Long.class, Role.IDENTIFIER),
                new Structured.Component("Me", Long.class, Role.MEASURE)));
    InMemoryDataset right =
        new InMemoryDataset(
            List.of(List.of("a", 1L, 1L), List.of("a", 2L, 1L), List.of("b", 1L, 1L)),
            List.of(
                new Structured.Component("Id_1", String.class, Role.IDENTIFIER),
                new Structured.Component("Id_2", Long.class, Role.IDENTIFIER),
                new Structured.Component("Flag", Long.class, Role.MEASURE)));
    engine.getContext().setAttribute("left", left, ScriptContext.ENGINE_SCOPE);
    engine.getContext().setAttribute("right", right, ScriptContext.ENGINE_SCOPE);

    engine.eval(
        "DS_r := inner_join(left as l, right as r aggr Me_sum := sum(Me) group except Id_2);");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getColumnNames()).containsExactlyInAnyOrder("Id_1", "Me_sum");
    assertThat(result.getDataAsMap())
        .containsExactlyInAnyOrder(
            java.util.Map.of("Id_1", "a", "Me_sum", 30.0),
            java.util.Map.of("Id_1", "b", "Me_sum", 30.0));
  }
}
