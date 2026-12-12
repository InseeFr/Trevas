package fr.insee.vtl.coverage.tck;

import fr.insee.vtl.coverage.TCK;
import fr.insee.vtl.coverage.model.Folder;
import java.io.InputStream;
import java.util.List;
import org.apache.spark.sql.SparkSession;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AggregateOperatorsTckCaseTest {

  private TckCaseExecutor executor;

  @BeforeEach
  void setUp() {
    SparkSession spark =
        SparkSession.builder().appName("tck-aggregate-operators").master("local").getOrCreate();
    executor = new TckCaseExecutor(TckSparkScriptEngines.createVtlOnSpark(spark));
  }

  @Test
  void aggregateAnalyticMedianAndClauseAggrLeaves() throws Exception {
    InputStream raw = getClass().getClassLoader().getResourceAsStream("v2.1.zip");
    Assumptions.assumeTrue(raw != null, "Skipping: v2.1.zip not on classpath");
    try (InputStream in = raw) {
      List<Folder> roots = TCK.runTCK(in);
      List<TckLeafCase> leaves =
          TckFolders.collectLeaves(roots).stream()
              .filter(
                  c -> {
                    String path = c.displayPath();
                    // Aggregate invocation ex_2 / Analytic invocation expect Number for sum of
                    // Integer; VTL keeps INTEGER (see Sum ex_1 + sdmx-twg/vtl#708). Skip fixture
                    // mismatches rather than promoting sum to Double.
                    if (path.contains("Aggregate invocation » ex_2")
                        || path.contains("Analytic invocation » ex_1")) {
                      return false;
                    }
                    return path.contains("Aggregate invocation")
                        || path.contains("Median value")
                        || path.contains("Clause operators » Aggregation");
                  })
              .toList();
      Assumptions.assumeFalse(leaves.isEmpty(), "No aggregate/analytic leaves found");
      SoftAssertions softly = new SoftAssertions();
      for (TckLeafCase leaf : leaves) {
        softly
            .assertThatCode(() -> executor.run(leaf.payload(), leaf.displayPath()))
            .as(leaf.displayPath())
            .doesNotThrowAnyException();
      }
      softly.assertAll();
    }
  }
}
