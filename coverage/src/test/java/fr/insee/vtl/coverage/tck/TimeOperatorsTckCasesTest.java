package fr.insee.vtl.coverage.tck;

import fr.insee.vtl.coverage.TCK;
import fr.insee.vtl.coverage.model.Folder;
import java.io.InputStream;
import java.util.List;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Focused TCK leaves whose packaged fixtures need {@link TckFixtureRepair}. */
class TimeOperatorsTckCasesTest {

  private TckCaseExecutor executor;

  @BeforeEach
  void setUp() {
    SparkSession spark =
        SparkSession.builder().appName("tck-time-ops").master("local").getOrCreate();
    executor = new TckCaseExecutor(TckSparkScriptEngines.createVtlOnSpark(spark));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "Duration to number days",
        "Number days to duration » ex_1",
        "Number days to duration » ex_2",
        "Flow to stock » ex_1",
        "Stock to flow » ex_1"
      })
  void repairedTimeLeaf(String pathFragment) throws Exception {
    InputStream raw = getClass().getClassLoader().getResourceAsStream("v2.1.zip");
    Assumptions.assumeTrue(raw != null, "Skipping: v2.1.zip not on classpath");
    try (InputStream in = raw) {
      List<Folder> roots = TCK.runTCK(in);
      TckLeafCase leaf =
          TckFolders.collectLeaves(roots).stream()
              .filter(c -> c.displayPath().contains(pathFragment))
              .findFirst()
              .orElseThrow(
                  () -> new AssertionError("TCK leaf not found for fragment: " + pathFragment));
      executor.run(leaf.payload(), leaf.displayPath());
    }
  }
}
