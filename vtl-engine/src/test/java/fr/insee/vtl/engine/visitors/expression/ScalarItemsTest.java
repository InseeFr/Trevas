package fr.insee.vtl.engine.visitors.expression;

import static org.assertj.core.api.Assertions.assertThat;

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

/** {@code scalarItem} CAST applies the target type (subspace / lists / UDO defaults). */
class ScalarItemsTest {

  private ScriptEngine engine;

  @BeforeEach
  void setUp() {
    engine = new ScriptEngineManager().getEngineByName("vtl");
  }

  @Test
  void subspaceCastIntegerAppliesType() throws ScriptException {
    InMemoryDataset ds =
        new InMemoryDataset(
            List.of(Map.of("id", 1L, "me", 10L), Map.of("id", 2L, "me", 20L)),
            Map.of("id", Long.class, "me", Long.class),
            Map.of("id", Dataset.Role.IDENTIFIER, "me", Dataset.Role.MEASURE));
    engine.getContext().setAttribute("ds", ds, ScriptContext.ENGINE_SCOPE);

    engine.eval("res := ds[sub id = cast(\"1\", integer)];");

    Dataset res = (Dataset) engine.getContext().getAttribute("res");
    assertThat(res.getDataAsMap()).containsExactly(Map.of("me", 10L));
  }

  @Test
  void inListCastNumberAppliesType() throws ScriptException {
    engine.eval("ok := 1.5 in {cast(\"1.5\", number)};");
    assertThat(engine.getContext().getAttribute("ok")).isEqualTo(true);
  }

  @Test
  void udoDefaultCastIntegerAppliesType() throws ScriptException {
    engine.eval(
        """
        define operator add1 (x integer default cast("1", integer)) returns integer is
          x + 1
        end operator;
        r := add1(_);
        """);
    assertThat(engine.getContext().getAttribute("r")).isEqualTo(2L);
  }

  @Test
  void udoDefaultCastBooleanAppliesType() throws ScriptException {
    engine.eval(
        """
        define operator flag (x boolean default cast("true", boolean)) returns boolean is
          x
        end operator;
        r := flag(_);
        """);
    assertThat(engine.getContext().getAttribute("r")).isEqualTo(true);
  }
}
