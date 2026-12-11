package fr.insee.vtl.engine.visitors.expression.functions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ExistsInTest {

  private ScriptEngine engine;

  @BeforeEach
  void setUp() {
    engine = new ScriptEngineManager().getEngineByName("vtl");
  }

  private static InMemoryDataset left() {
    return new InMemoryDataset(
        List.of(
            row("2012", "B", "Total", "Total", 11094850L),
            row("2012", "G", "Total", "Total", 11123034L),
            row("2012", "S", "Total", "Total", 46818219L),
            row("2012", "M", "Total", "Total", 417546L),
            row("2012", "F", "Total", "Total", 5401267L),
            row("2012", "W", "Total", "Total", 7954662L)),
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

  private static InMemoryDataset right() {
    return new InMemoryDataset(
        List.of(
            row("2012", "B", "Total", "Total", 0L),
            row("2012", "G", "Total", "M", 0L),
            row("2012", "S", "Total", "Total", 0L),
            row("2012", "M", "Total", "M", 0L),
            row("2012", "F", "Total", "Total", 0L),
            row("2012", "W", "Total", "Total", 0L)),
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

  private static Map<String, Object> row(
      String id1, String id2, String id3, String id4, Long me1) {
    Map<String, Object> row = new HashMap<>();
    row.put("Id_1", id1);
    row.put("Id_2", id2);
    row.put("Id_3", id3);
    row.put("Id_4", id4);
    row.put("Me_1", me1);
    return row;
  }

  private static Map<String, Object> boolRow(
      String id1, String id2, String id3, String id4, boolean exists) {
    Map<String, Object> row = new HashMap<>();
    row.put("Id_1", id1);
    row.put("Id_2", id2);
    row.put("Id_3", id3);
    row.put("Id_4", id4);
    row.put(DefaultMeasureNames.BOOL_VAR, exists);
    return row;
  }

  private void bindOperands() {
    ScriptContext context = engine.getContext();
    context.getBindings(ScriptContext.ENGINE_SCOPE).put("DS_1", left());
    context.getBindings(ScriptContext.ENGINE_SCOPE).put("DS_2", right());
  }

  @Test
  void testExistsInAll() throws ScriptException {
    bindOperands();
    engine.eval("DS_r := exists_in(DS_1, DS_2, all);");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getDataAsMap())
        .containsExactly(
            boolRow("2012", "B", "Total", "Total", true),
            boolRow("2012", "G", "Total", "Total", false),
            boolRow("2012", "S", "Total", "Total", true),
            boolRow("2012", "M", "Total", "Total", false),
            boolRow("2012", "F", "Total", "Total", true),
            boolRow("2012", "W", "Total", "Total", true));
  }

  @Test
  void testExistsInDefaultRetainIsAll() throws ScriptException {
    bindOperands();
    engine.eval("DS_r := exists_in(DS_1, DS_2);");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getDataAsMap()).hasSize(6);
  }

  @Test
  void testExistsInRetainTrue() throws ScriptException {
    bindOperands();
    engine.eval("DS_r := exists_in(DS_1, DS_2, true);");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getDataAsMap())
        .containsExactly(
            boolRow("2012", "B", "Total", "Total", true),
            boolRow("2012", "S", "Total", "Total", true),
            boolRow("2012", "F", "Total", "Total", true),
            boolRow("2012", "W", "Total", "Total", true));
  }

  @Test
  void testExistsInRetainFalse() throws ScriptException {
    bindOperands();
    engine.eval("DS_r := exists_in(DS_1, DS_2, false);");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getDataAsMap())
        .containsExactly(
            boolRow("2012", "G", "Total", "Total", false),
            boolRow("2012", "M", "Total", "Total", false));
  }

  @Test
  void testExistsInRejectsDisjointIdentifiers() {
    InMemoryDataset left =
        new InMemoryDataset(
            List.of(),
            Map.of("a", String.class, "me", Long.class),
            Map.of("a", Dataset.Role.IDENTIFIER, "me", Dataset.Role.MEASURE));
    InMemoryDataset right =
        new InMemoryDataset(
            List.of(),
            Map.of("b", String.class, "me", Long.class),
            Map.of("b", Dataset.Role.IDENTIFIER, "me", Dataset.Role.MEASURE));
    ScriptContext context = engine.getContext();
    context.getBindings(ScriptContext.ENGINE_SCOPE).put("ds1", left);
    context.getBindings(ScriptContext.ENGINE_SCOPE).put("ds2", right);

    assertThatThrownBy(() -> engine.eval("r := exists_in(ds1, ds2);"))
        .hasMessageContaining("identifier set");
  }
}
