package fr.insee.vtl;

import static org.assertj.core.api.Assertions.assertThat;

import fr.insee.vtl.engine.VtlScriptEngine;
import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.PersistentDataset;
import fr.insee.vtl.model.Structured;
import fr.insee.vtl.sdmx.SDMXVTLWorkflow;
import io.sdmx.api.io.IReadableDataLocation;
import io.sdmx.utils.core.io.ReadableDataLocationTmp;
import java.util.List;
import java.util.Map;
import javax.script.ScriptContext;
import javax.script.ScriptEngine;
import javax.script.ScriptEngineManager;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

public class SDMXVTLWorkflowTest {

  private ScriptEngine engine;

  @BeforeEach
  public void setUp() {
    SparkSession.builder().appName("test").master("local").getOrCreate();

    ScriptEngineManager mgr = new ScriptEngineManager();
    engine = mgr.getEngineByExtension("vtl");

    engine.put(VtlScriptEngine.PROCESSING_ENGINE_NAMES, "spark4");
  }

  @Test
  @Disabled("Temporary: registry.sdmx.io often returns 503")
  void testRefFromRepo() {

    String url =
        "https://registry.sdmx.io/sdmx/v2/structure/transformationscheme/FR1/BPE_CENSUS/+/?format=sdmx-3.0&references=all";
    IReadableDataLocation rdl = new ReadableDataLocationTmp(url);
    SDMXVTLWorkflow sdmxVtlWorkflow = new SDMXVTLWorkflow(engine, rdl, Map.of());

    System.out.println(sdmxVtlWorkflow.getTransformationsVTL());

    engine.getBindings(ScriptContext.ENGINE_SCOPE).putAll(sdmxVtlWorkflow.getMappedEmptyDatasets());
    Map<String, PersistentDataset> result = sdmxVtlWorkflow.run();
    assertThat(result).containsKeys("BPE_CENSUS_NUTS3_2021", "BPE_MUNICIPALITY", "BPE_NUTS3");
  }

  @Test
  void testGetEmptyDataset() {
    IReadableDataLocation rdl =
        new ReadableDataLocationTmp("src/test/resources/DSD_BPE_CENSUS.xml");
    SDMXVTLWorkflow sdmxVtlWorkflow = new SDMXVTLWorkflow(engine, rdl, Map.of());
    Map<String, Dataset> emptyDatasets = sdmxVtlWorkflow.getMappedEmptyDatasets();

    engine.getBindings(ScriptContext.ENGINE_SCOPE).putAll(emptyDatasets);
    Map<String, PersistentDataset> result = sdmxVtlWorkflow.run();
    assertThat(result).containsKeys("BPE_CENSUS_NUTS3_2021", "BPE_MUNICIPALITY", "BPE_NUTS3");

    assertThat(result.get("BPE_CENSUS_NUTS3_2021").getDataStructure())
        .isEqualTo(
            new Structured.DataStructure(
                List.of(
                    new Structured.Component(
                        "facility_type", String.class, Dataset.Role.IDENTIFIER),
                    new Structured.Component("TIME_PERIOD", String.class, Dataset.Role.IDENTIFIER),
                    new Structured.Component("nuts3", String.class, Dataset.Role.IDENTIFIER),
                    new Structured.Component(
                        "pract_per_10000_inhabitants", Double.class, Dataset.Role.MEASURE))));
    assertThat(result.get("BPE_MUNICIPALITY").getDataStructure())
        .isEqualTo(
            new Structured.DataStructure(
                List.of(
                    new Structured.Component(
                        "facility_type", String.class, Dataset.Role.IDENTIFIER),
                    new Structured.Component("municipality", String.class, Dataset.Role.IDENTIFIER),
                    new Structured.Component("TIME_PERIOD", String.class, Dataset.Role.IDENTIFIER),
                    new Structured.Component("nb", Long.class, Dataset.Role.MEASURE))));
    assertThat(result.get("BPE_NUTS3").getDataStructure())
        .isEqualTo(
            new Structured.DataStructure(
                List.of(
                    new Structured.Component("TIME_PERIOD", String.class, Dataset.Role.IDENTIFIER),
                    new Structured.Component(
                        "facility_type", String.class, Dataset.Role.IDENTIFIER),
                    new Structured.Component("nuts3", String.class, Dataset.Role.IDENTIFIER),
                    new Structured.Component("nb", Long.class, Dataset.Role.MEASURE))));
  }

  @Test
  public void testGetRulesetsVTL() {
    IReadableDataLocation rdl =
        new ReadableDataLocationTmp("src/test/resources/DSD_BPE_CENSUS.xml");
    SDMXVTLWorkflow sdmxVtlWorkflow = new SDMXVTLWorkflow(engine, rdl, Map.of());
    assertThat(sdmxVtlWorkflow.getRulesetsVTL())
        .isEqualToIgnoringWhitespace(
            "define datapoint ruleset UNIQUE_MUNICIPALITY (variable DEPCOM) is\n"
                + "                          MUNICIPALITY_FORMAT_RULE : match_characters(DEPCOM, \"[0-9]{5}|2[A-B][0-9]{3}\") errorcode\n"
                + "                          \"Municipality code is not in the correct format\"\n"
                + "                          end datapoint ruleset;\n"
                + "  \n"
                + "  define datapoint ruleset NUTS3_TYPES (variable facility_type, nb) is\n"
                + "                          BOWLING_ALLEY_RULE : when facility_type = \"F102\" then nb > 10 errorcode \"Not enough bowling\n"
                + "                          alleys\"\n"
                + "                          end datapoint ruleset;");
  }

  @Test
  public void testGetTransformationsVTL() {
    IReadableDataLocation rdl =
        new ReadableDataLocationTmp("src/test/resources/DSD_BPE_CENSUS.xml");
    SDMXVTLWorkflow sdmxVtlWorkflow = new SDMXVTLWorkflow(engine, rdl, Map.of());
    assertThat(sdmxVtlWorkflow.getTransformationsVTL())
        .isEqualToIgnoringWhitespace(
            "// Validation of municipality code in input file\n"
                + "CHECK_MUNICIPALITY := check_datapoint(BPE_DETAIL_VTL, UNIQUE_MUNICIPALITY invalid);\n"
                + "\n"
                + "// Clean BPE input database\n"
                + "BPE_DETAIL_CLEAN := BPE_DETAIL_VTL [drop LAMBERT_X, LAMBERT_Y]\n"
                + "                        [rename ID_EQUIPEMENT to id, TYPEQU to facility_type, DEPCOM to municipality, REF_YEAR to year];\n"
                + "\n"
                + "// BPE aggregation by municipality, type and year\n"
                + "BPE_MUNICIPALITY <- BPE_DETAIL_CLEAN [aggr nb := count(id) group by municipality, year, facility_type] [rename year\n"
                + "                        to TIME_PERIOD];\n"
                + "\n"
                + "// BPE aggregation by NUTS 3, type and year\n"
                + "BPE_NUTS3 <- BPE_MUNICIPALITY [calc nuts3 := if substr(municipality,1,2) = \"97\" then substr(municipality,1,3)\n"
                + "                        else substr(municipality,1,2)]\n"
                + "                        [aggr nb := count(nb) group by TIME_PERIOD, nuts3, facility_type];\n"
                + "\n"
                + "// BPE validation of facility types by NUTS 3\n"
                + "CHECK_NUTS3_TYPES := check_datapoint(BPE_NUTS3, NUTS3_TYPES invalid);\n"
                + "\n"
                + "// Prepare 2021 census dataset by NUTS 3\n"
                + "CENSUS_NUTS3_2021 := LEGAL_POP [rename REF_AREA to nuts3, POP_TOT to pop]\n"
                + "                        [filter TIME_PERIOD = \"2021\"]\n"
                + "                        [calc pop := cast(pop, integer)]\n"
                + "                        [drop NB_COM, POP_MUNI];\n"
                + "\n"
                + "// Extract dataset on general practitioners from BPE by NUTS 3 in 2021\n"
                + "GENERAL_PRACT_NUTS3_2021 := BPE_NUTS3 [filter facility_type = \"D201\" and TIME_PERIOD = \"2021\"];\n"
                + "\n"
                + "// Merge practitioners and legal population datasets by NUTS 3 in 2021\n"
                + "//                         and compute an indicator\n"
                + "BPE_CENSUS_NUTS3_2021 <- inner_join(GENERAL_PRACT_NUTS3_2021, CENSUS_NUTS3_2021 using nuts3, TIME_PERIOD)\n"
                + "                        [calc pract_per_10000_inhabitants := nb / pop * 10000]\n"
                + "                        [drop nb, pop];");
  }
}
