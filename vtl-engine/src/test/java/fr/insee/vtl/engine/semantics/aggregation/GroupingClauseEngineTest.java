package fr.insee.vtl.engine.semantics.aggregation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.Dataset.Role;
import fr.insee.vtl.model.InMemoryDataset;
import java.util.List;
import java.util.Map;
import javax.script.ScriptContext;
import javax.script.ScriptEngine;
import javax.script.ScriptEngineManager;
import javax.script.ScriptException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Engine coverage for {@code group except} / {@code group all} (fix #338 / #339). */
class GroupingClauseEngineTest {

  private ScriptEngine engine;

  @BeforeEach
  void setUp() {
    engine = new ScriptEngineManager().getEngineByName("vtl");
  }

  @Test
  void groupExceptEqualsGroupByComplement() throws ScriptException {
    // VTL RM: avg(DS group by Id_1) ≡ avg(DS group except Id_2, Id_3)
    InMemoryDataset ds1 =
        new InMemoryDataset(
            List.of(
                Map.of("Id_1", 2010L, "Id_2", "E", "Id_3", "XX", "Me_1", 20D),
                Map.of("Id_1", 2010L, "Id_2", "B", "Id_3", "XX", "Me_1", 1D),
                Map.of("Id_1", 2010L, "Id_2", "R", "Id_3", "XX", "Me_1", 1D),
                Map.of("Id_1", 2010L, "Id_2", "F", "Id_3", "YY", "Me_1", 23D),
                Map.of("Id_1", 2011L, "Id_2", "E", "Id_3", "XX", "Me_1", 20D),
                Map.of("Id_1", 2011L, "Id_2", "B", "Id_3", "ZZ", "Me_1", 1D),
                Map.of("Id_1", 2011L, "Id_2", "R", "Id_3", "YY", "Me_1", -1D),
                Map.of("Id_1", 2011L, "Id_2", "F", "Id_3", "XX", "Me_1", 20D),
                Map.of("Id_1", 2012L, "Id_2", "L", "Id_3", "ZZ", "Me_1", 40D),
                Map.of("Id_1", 2012L, "Id_2", "E", "Id_3", "YY", "Me_1", 30D)),
            Map.of(
                "Id_1",
                Long.class,
                "Id_2",
                String.class,
                "Id_3",
                String.class,
                "Me_1",
                Double.class),
            Map.of(
                "Id_1",
                Role.IDENTIFIER,
                "Id_2",
                Role.IDENTIFIER,
                "Id_3",
                Role.IDENTIFIER,
                "Me_1",
                Role.MEASURE));

    ScriptContext context = engine.getContext();
    context.setAttribute("ds1", ds1, ScriptContext.ENGINE_SCOPE);

    engine.eval("byId := avg(ds1 group by Id_1);");
    engine.eval("exceptIds := avg(ds1 group except Id_2, Id_3);");

    Dataset byId = (Dataset) context.getAttribute("byId");
    Dataset exceptIds = (Dataset) context.getAttribute("exceptIds");

    assertThat(exceptIds.getColumnNames()).containsExactlyElementsOf(byId.getColumnNames());
    assertThat(exceptIds.getDataAsMap()).containsExactlyInAnyOrderElementsOf(byId.getDataAsMap());
  }

  @Test
  void groupExceptInAggrClauseDropsListedIdentifiers() throws ScriptException {
    InMemoryDataset ds1 =
        new InMemoryDataset(
            List.of(
                Map.of("Id_1", 1L, "Id_2", "A", "Id_3", "XX", "Me_1", 0L),
                Map.of("Id_1", 1L, "Id_2", "A", "Id_3", "YY", "Me_1", 2L),
                Map.of("Id_1", 1L, "Id_2", "B", "Id_3", "XX", "Me_1", 3L),
                Map.of("Id_1", 1L, "Id_2", "B", "Id_3", "YY", "Me_1", 5L),
                Map.of("Id_1", 2L, "Id_2", "A", "Id_3", "XX", "Me_1", 7L),
                Map.of("Id_1", 2L, "Id_2", "A", "Id_3", "YY", "Me_1", 2L)),
            Map.of(
                "Id_1", Long.class, "Id_2", String.class, "Id_3", String.class, "Me_1", Long.class),
            Map.of(
                "Id_1",
                Role.IDENTIFIER,
                "Id_2",
                Role.IDENTIFIER,
                "Id_3",
                Role.IDENTIFIER,
                "Me_1",
                Role.MEASURE));

    engine.getContext().setAttribute("ds1", ds1, ScriptContext.ENGINE_SCOPE);
    engine.eval("res := ds1[aggr Me_3 := min(Me_1) group except Id_3];");

    Dataset res = (Dataset) engine.getContext().getAttribute("res");
    assertThat(res.getColumnNames()).containsExactlyInAnyOrder("Id_1", "Id_2", "Me_3");
    assertThat(res.getDataAsMap())
        .containsExactlyInAnyOrder(
            Map.of("Id_1", 1L, "Id_2", "A", "Me_3", 0L),
            Map.of("Id_1", 1L, "Id_2", "B", "Me_3", 3L),
            Map.of("Id_1", 2L, "Id_2", "A", "Me_3", 2L));
  }

  @Test
  void groupAllConvertsIdentifierInPlaceAndKeepsOthers() throws ScriptException {
    InMemoryDataset ds1 =
        new InMemoryDataset(
            List.of(
                Map.of("name", "Hadrien", "country", "norway", "age", 10L),
                Map.of("name", "Nico", "country", "france", "age", 11L),
                Map.of("name", "Franck", "country", "france", "age", 12L),
                Map.of("name", "pengfei", "country", "france", "age", 13L)),
            Map.of("name", String.class, "country", String.class, "age", Long.class),
            Map.of("name", Role.IDENTIFIER, "country", Role.IDENTIFIER, "age", Role.MEASURE));

    engine.getContext().setAttribute("ds1", ds1, ScriptContext.ENGINE_SCOPE);
    // Official GROUP ALL has no conversion expr; length is a calc measure, then group by keys.
    engine.eval(
        "res := ds1[calc name_len := length(name)]"
            + "[aggr test := sum(age) group by name_len, country];");

    Dataset res = (Dataset) engine.getContext().getAttribute("res");
    assertThat(res.getDataAsMap())
        .containsExactlyInAnyOrder(
            Map.of("name_len", 7L, "country", "norway", "test", 10L),
            Map.of("name_len", 4L, "country", "france", "test", 11L),
            Map.of("name_len", 6L, "country", "france", "test", 12L),
            Map.of("name_len", 7L, "country", "france", "test", 13L));
  }

  @Test
  void groupExceptRejectsNonIdentifier() {
    InMemoryDataset ds1 =
        new InMemoryDataset(
            List.of(Map.of("id", 1L, "me", 2L)),
            Map.of("id", Long.class, "me", Long.class),
            Map.of("id", Role.IDENTIFIER, "me", Role.MEASURE));
    engine.getContext().setAttribute("ds1", ds1, ScriptContext.ENGINE_SCOPE);

    assertThatThrownBy(() -> engine.eval("res := sum(ds1 group except me);"))
        .isInstanceOf(ScriptException.class)
        .hasMessageContaining("not an identifier");
  }

  @Test
  void groupByAllowsAttributesAndPromotesToIdentifier() throws ScriptException {
    // SDMX-style: group by Attribute components (e.g. BPE municipality); they become Identifiers.
    InMemoryDataset ds1 =
        new InMemoryDataset(
            List.of(
                Map.of("id", "a", "municipality", "75001", "nb", 1L),
                Map.of("id", "b", "municipality", "75001", "nb", 1L),
                Map.of("id", "c", "municipality", "75002", "nb", 1L)),
            Map.of("id", String.class, "municipality", String.class, "nb", Long.class),
            Map.of("id", Role.IDENTIFIER, "municipality", Role.ATTRIBUTE, "nb", Role.MEASURE));
    engine.getContext().setAttribute("ds1", ds1, ScriptContext.ENGINE_SCOPE);

    engine.eval("res := ds1[aggr cnt := count(id) group by municipality];");
    Dataset res = (Dataset) engine.getContext().getAttribute("res");
    assertThat(res.getDataStructure().get("municipality").getRole()).isEqualTo(Role.IDENTIFIER);
    assertThat(res.getDataAsMap())
        .containsExactlyInAnyOrder(
            Map.of("municipality", "75001", "cnt", 2L), Map.of("municipality", "75002", "cnt", 1L));
  }
}
