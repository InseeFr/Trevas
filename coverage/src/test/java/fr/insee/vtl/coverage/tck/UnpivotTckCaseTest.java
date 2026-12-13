package fr.insee.vtl.coverage.tck;

import fr.insee.vtl.coverage.TCK;
import fr.insee.vtl.coverage.model.Folder;
import java.io.InputStream;
import java.util.List;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class UnpivotTckCaseTest {

  private TckCaseExecutor executor;

  @BeforeEach
  void setUp() {
    SparkSession spark =
        SparkSession.builder().appName("tck-unpivot").master("local").getOrCreate();
    executor = new TckCaseExecutor(TckSparkScriptEngines.createVtlOnSpark(spark));
  }

  @Test
  void unpivotEx1() throws Exception {
    InputStream raw = getClass().getClassLoader().getResourceAsStream("v2.1.zip");
    Assumptions.assumeTrue(raw != null, "Skipping: v2.1.zip not on classpath");
    try (InputStream in = raw) {
      List<Folder> roots = TCK.runTCK(in);
      TckLeafCase leaf =
          TckFolders.collectLeaves(roots).stream()
              .filter(c -> c.displayPath().contains("Unpivoting"))
              .findFirst()
              .orElseThrow(() -> new AssertionError("Unpivoting leaf not found"));
      executor.run(leaf.payload(), leaf.displayPath());
    }
  }
}
