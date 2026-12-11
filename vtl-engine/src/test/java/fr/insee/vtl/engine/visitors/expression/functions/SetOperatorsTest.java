package fr.insee.vtl.engine.visitors.expression.functions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

class SetOperatorsTest {

  private ScriptEngine engine;

  @BeforeEach
  void setUp() {
    engine = new ScriptEngineManager().getEngineByName("vtl");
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
  void testIntersectSpecExample() throws ScriptException {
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
    context.getBindings(ScriptContext.ENGINE_SCOPE).put("DS_1", ds1);
    context.getBindings(ScriptContext.ENGINE_SCOPE).put("DS_2", ds2);

    engine.eval("DS_r := intersect(DS_1, DS_2);");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getDataAsMap())
        .containsExactly(
            Map.of("Id_1", "2012", "Id_2", "G", "Id_3", "Total", "Id_4", "Total", "Me_1", 2L));
  }

  @Test
  void testIntersectIncompatibleStructure() {
    InMemoryDataset ds1 =
        new InMemoryDataset(
            List.of(),
            Map.of("id", String.class, "me", Long.class),
            Map.of("id", Dataset.Role.IDENTIFIER, "me", Dataset.Role.MEASURE));
    InMemoryDataset ds2 =
        new InMemoryDataset(
            List.of(),
            Map.of("id", String.class, "other", Long.class),
            Map.of("id", Dataset.Role.IDENTIFIER, "other", Dataset.Role.MEASURE));
    ScriptContext context = engine.getContext();
    context.getBindings(ScriptContext.ENGINE_SCOPE).put("ds1", ds1);
    context.getBindings(ScriptContext.ENGINE_SCOPE).put("ds2", ds2);

    assertThatThrownBy(() -> engine.eval("r := intersect(ds1, ds2);"))
        .hasMessageContaining("incompatible");
  }

  @Test
  void testSetDiffKeepsLeftExclusiveRows() throws ScriptException {
    InMemoryDataset ds1 =
        ds(
            List.of(
                Map.of("Id_1", "2012", "Id_2", "B", "Id_3", "Total", "Id_4", "Total", "Me_1", 1L),
                Map.of("Id_1", "2012", "Id_2", "G", "Id_3", "Total", "Id_4", "Total", "Me_1", 2L),
                Map.of("Id_1", "2012", "Id_2", "F", "Id_3", "Total", "Id_4", "Total", "Me_1", 3L)));
    InMemoryDataset ds2 =
        ds(
            List.of(
                Map.of("Id_1", "2012", "Id_2", "G", "Id_3", "Total", "Id_4", "Total", "Me_1", 99L),
                Map.of(
                    "Id_1", "2012", "Id_2", "M", "Id_3", "Total", "Id_4", "Total", "Me_1", 40L)));
    ScriptContext context = engine.getContext();
    context.getBindings(ScriptContext.ENGINE_SCOPE).put("DS_1", ds1);
    context.getBindings(ScriptContext.ENGINE_SCOPE).put("DS_2", ds2);

    engine.eval("DS_r := setdiff(DS_1, DS_2);");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getDataAsMap())
        .containsExactlyInAnyOrder(
            Map.of("Id_1", "2012", "Id_2", "B", "Id_3", "Total", "Id_4", "Total", "Me_1", 1L),
            Map.of("Id_1", "2012", "Id_2", "F", "Id_3", "Total", "Id_4", "Total", "Me_1", 3L));
  }

  @Test
  void testSymDiffExclusiveSides() throws ScriptException {
    InMemoryDataset ds1 =
        ds(
            List.of(
                Map.of("Id_1", "2012", "Id_2", "B", "Id_3", "Total", "Id_4", "Total", "Me_1", 1L),
                Map.of("Id_1", "2012", "Id_2", "G", "Id_3", "Total", "Id_4", "Total", "Me_1", 2L)));
    InMemoryDataset ds2 =
        ds(
            List.of(
                Map.of("Id_1", "2012", "Id_2", "G", "Id_3", "Total", "Id_4", "Total", "Me_1", 2L),
                Map.of(
                    "Id_1", "2012", "Id_2", "M", "Id_3", "Total", "Id_4", "Total", "Me_1", 40L)));
    ScriptContext context = engine.getContext();
    context.getBindings(ScriptContext.ENGINE_SCOPE).put("DS_1", ds1);
    context.getBindings(ScriptContext.ENGINE_SCOPE).put("DS_2", ds2);

    engine.eval("DS_r := symdiff(DS_1, DS_2);");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getDataAsMap())
        .containsExactlyInAnyOrder(
            Map.of("Id_1", "2012", "Id_2", "B", "Id_3", "Total", "Id_4", "Total", "Me_1", 1L),
            Map.of("Id_1", "2012", "Id_2", "M", "Id_3", "Total", "Id_4", "Total", "Me_1", 40L));
  }
}
