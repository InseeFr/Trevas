package fr.insee.vtl.engine.semantics.hierarchy;

import static fr.insee.vtl.model.Dataset.Role;
import static org.assertj.core.api.Assertions.assertThat;

import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.InMemoryDataset;
import fr.insee.vtl.model.Structured;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.script.ScriptContext;
import javax.script.ScriptEngine;
import javax.script.ScriptEngineManager;
import javax.script.ScriptException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** VTL 2.1 {@code hierarchy} roll-up - RM Hierarchical roll-up ex_1 / ex_2 / ex_3. */
public class HierarchyOperatorsTest {

  private static final String HR =
      """
      define hierarchical ruleset HR_1 (valuedomain rule VD_1) is
          A = J + K + L;
          B = M + N + O;
          C = P + Q;
          D = R + S;
          E = T + U + V;
          F = Y + W + Z;
          G = B + C;
          H = D + E;
          I = D + G
      end hierarchical ruleset;
      """;

  private ScriptEngine engine;

  @BeforeEach
  public void setUp() {
    engine = new ScriptEngineManager().getEngineByName("vtl");
  }

  @Test
  public void hierarchyNonNull_rmEx1() throws ScriptException {
    bindDs1();
    engine.eval(HR + "DS_r := hierarchy(DS_1, HR_1 rule Id_2 non_null);");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getDataAsMap())
        .containsExactlyInAnyOrder(
            row("2010", "B", 11L, "Dx"), row("2010", "C", 0L, "Pz"), row("2010", "G", 11L, "Dx"));
  }

  @Test
  public void hierarchyNonZero_rmEx2() throws ScriptException {
    bindDs1();
    engine.eval(HR + "DS_r := hierarchy(DS_1, HR_1 rule Id_2 non_zero);");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getDataAsMap())
        .containsExactlyInAnyOrder(
            row("2010", "B", 11L, "Dx"),
            row("2010", "D", 3L, null),
            row("2010", "E", null, "Bq"),
            row("2010", "G", 11L, "Dx"),
            row("2010", "H", null, null),
            row("2010", "I", 14L, null));
  }

  @Test
  public void hierarchyPartialNull_rmEx3() throws ScriptException {
    bindDs1();
    engine.eval(HR + "DS_r := hierarchy(DS_1, HR_1 rule Id_2 partial_null);");
    Dataset result = (Dataset) engine.getContext().getAttribute("DS_r");
    assertThat(result.getDataAsMap())
        .containsExactlyInAnyOrder(
            row("2010", "B", 11L, "Dx"),
            row("2010", "C", 0L, "Pz"),
            row("2010", "D", null, null),
            row("2010", "E", null, "Bq"),
            row("2010", "G", 11L, "Dx"),
            row("2010", "H", null, null),
            row("2010", "I", null, null));
  }

  private void bindDs1() {
    List<List<Object>> data = new ArrayList<>();
    data.add(List.of("2010", "M", 2L, "Dx"));
    data.add(List.of("2010", "N", 5L, "Pz"));
    data.add(List.of("2010", "O", 4L, "Pz"));
    data.add(List.of("2010", "P", 7L, "Pz"));
    data.add(List.of("2010", "Q", -7L, "Pz"));
    data.add(List.of("2010", "S", 3L, "Ay"));
    data.add(List.of("2010", "T", 9L, "Bq"));
    data.add(listOfNullable("2010", "U", null, "Nj"));
    data.add(List.of("2010", "V", 6L, "Ko"));
    InMemoryDataset ds1 =
        new InMemoryDataset(
            data,
            List.of(
                new Structured.Component("Id_1", String.class, Role.IDENTIFIER),
                new Structured.Component("Id_2", String.class, Role.IDENTIFIER),
                new Structured.Component("Me_1", Long.class, Role.MEASURE),
                new Structured.Component("At_1", String.class, Role.VIRALATTRIBUTE)));
    engine.getContext().setAttribute("DS_1", ds1, ScriptContext.ENGINE_SCOPE);
  }

  private static List<Object> listOfNullable(Object... values) {
    List<Object> list = new ArrayList<>(values.length);
    for (Object v : values) {
      list.add(v);
    }
    return list;
  }

  private static Map<String, Object> row(String id1, String id2, Long me, String at) {
    Map<String, Object> map = new HashMap<>();
    map.put("Id_1", id1);
    map.put("Id_2", id2);
    map.put("Me_1", me);
    map.put("At_1", at);
    return map;
  }
}
