package fr.insee.vtl.engine.semantics.clause;

import static fr.insee.vtl.model.Dataset.Role;
import static org.assertj.core.api.Assertions.assertThat;

import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.InMemoryDataset;
import fr.insee.vtl.model.Structured;
import java.util.List;
import java.util.Map;
import javax.script.ScriptContext;
import javax.script.ScriptEngine;
import javax.script.ScriptEngineManager;
import javax.script.ScriptException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** VTL 2.1 {@code unpivot} - RM Clause operators / Unpivoting ex_1. */
public class UnpivotClauseTest {

  private ScriptEngine engine;

  @BeforeEach
  public void setUp() {
    engine = new ScriptEngineManager().getEngineByName("vtl");
  }

  @Test
  public void unpivot_rmEx1() throws ScriptException {
    InMemoryDataset ds1 =
        new InMemoryDataset(
            List.of(List.of(1L, 5L, 2L, 7L), List.of(2L, 3L, 4L, 9L)),
            List.of(
                new Structured.Component("Id_1", Long.class, Role.IDENTIFIER),
                new Structured.Component("A", Long.class, Role.MEASURE),
                new Structured.Component("B", Long.class, Role.MEASURE),
                new Structured.Component("C", Long.class, Role.MEASURE)));
    engine.getContext().setAttribute("DS_1", ds1, ScriptContext.ENGINE_SCOPE);

    engine.eval("DS_r := DS_1 [ unpivot Id_2, Me_1 ];");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");

    assertThat(result.getDataStructure().get("Id_2").getRole()).isEqualTo(Role.IDENTIFIER);
    assertThat(result.getDataStructure().get("Me_1").getRole()).isEqualTo(Role.MEASURE);
    assertThat(result.getDataAsMap())
        .containsExactlyInAnyOrder(
            Map.of("Id_1", 1L, "Id_2", "A", "Me_1", 5L),
            Map.of("Id_1", 2L, "Id_2", "A", "Me_1", 3L),
            Map.of("Id_1", 1L, "Id_2", "B", "Me_1", 2L),
            Map.of("Id_1", 2L, "Id_2", "B", "Me_1", 4L),
            Map.of("Id_1", 1L, "Id_2", "C", "Me_1", 7L),
            Map.of("Id_1", 2L, "Id_2", "C", "Me_1", 9L));
  }

  @Test
  public void unpivotSkipsNullMeasures() throws ScriptException {
    engine.getContext().setAttribute("DS_1", dsWithNullB(), ScriptContext.ENGINE_SCOPE);
    engine.eval("DS_r := DS_1 [ unpivot Id_2, Me_1 ];");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getDataAsMap())
        .containsExactlyInAnyOrder(
            Map.of("Id_1", 1L, "Id_2", "A", "Me_1", 5L),
            Map.of("Id_1", 1L, "Id_2", "C", "Me_1", 7L));
  }

  private static InMemoryDataset dsWithNullB() {
    List<List<Object>> data = List.of(java.util.Arrays.asList(1L, 5L, null, 7L));
    return new InMemoryDataset(
        data,
        List.of(
            new Structured.Component("Id_1", Long.class, Role.IDENTIFIER),
            new Structured.Component("A", Long.class, Role.MEASURE),
            new Structured.Component("B", Long.class, Role.MEASURE),
            new Structured.Component("C", Long.class, Role.MEASURE)));
  }
}
