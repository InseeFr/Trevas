package fr.insee.vtl.coverage.tck;

import fr.insee.vtl.coverage.TCK;
import fr.insee.vtl.coverage.model.Folder;
import java.io.InputStream;
import java.util.List;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

class CheckHierarchyTckCaseTest {

  private TckCaseExecutor executor;

  @BeforeEach
  void setUp() {
    SparkSession spark =
        SparkSession.builder().appName("tck-check-hierarchy").master("local").getOrCreate();
    executor = new TckCaseExecutor(TckSparkScriptEngines.createVtlOnSpark(spark));
  }

  @Disabled(
      "v2.1.zip Check hierarchy ex_1 DS_r includes F under partial_null though no involved "
          + "Code Item exists in DS_1; contradicts check_hierarchy content.rst. Track upstream.")
  @Test
  void checkHierarchyEx1() throws Exception {
    InputStream raw = getClass().getClassLoader().getResourceAsStream("v2.1.zip");
    Assumptions.assumeTrue(raw != null, "Skipping: v2.1.zip not on classpath");
    try (InputStream in = raw) {
      List<Folder> roots = TCK.runTCK(in);
      TckLeafCase leaf =
          TckFolders.collectLeaves(roots).stream()
              .filter(c -> c.displayPath().contains("Check hierarchy"))
              .findFirst()
              .orElseThrow(() -> new AssertionError("Check hierarchy leaf not found in TCK zip"));
      executor.run(leaf.payload(), leaf.displayPath());
    }
  }
}
