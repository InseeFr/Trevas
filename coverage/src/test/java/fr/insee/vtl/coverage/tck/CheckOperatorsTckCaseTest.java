package fr.insee.vtl.coverage.tck;

import fr.insee.vtl.coverage.TCK;
import fr.insee.vtl.coverage.model.Folder;
import java.io.InputStream;
import java.util.List;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CheckOperatorsTckCaseTest {

  private TckCaseExecutor executor;

  @BeforeEach
  void setUp() {
    SparkSession spark =
        SparkSession.builder().appName("tck-check-operators").master("local").getOrCreate();
    executor = new TckCaseExecutor(TckSparkScriptEngines.createVtlOnSpark(spark));
  }

  @Test
  void checkDatapointAndCheckLeaves() throws Exception {
    InputStream raw = getClass().getClassLoader().getResourceAsStream("v2.1.zip");
    Assumptions.assumeTrue(raw != null, "Skipping: v2.1.zip not on classpath");
    try (InputStream in = raw) {
      List<Folder> roots = TCK.runTCK(in);
      List<TckLeafCase> leaves =
          TckFolders.collectLeaves(roots).stream()
              .filter(
                  c -> {
                    String path = c.displayPath();
                    return path.contains("Check datapoint")
                        || (path.contains("Data validation operators")
                            && path.contains("» Check »"));
                  })
              .toList();
      Assumptions.assumeFalse(leaves.isEmpty(), "No check / check_datapoint leaves found");
      for (TckLeafCase leaf : leaves) {
        executor.run(leaf.payload(), leaf.displayPath());
      }
    }
  }
}
