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

class NumericOperatorsTckCaseTest {

  private TckCaseExecutor executor;

  @BeforeEach
  void setUp() {
    SparkSession spark =
        SparkSession.builder().appName("tck-numeric-operators").master("local[*]").getOrCreate();
    executor = new TckCaseExecutor(TckSparkScriptEngines.createVtlOnSpark(spark));
  }

  @Test
  void numericOperatorLeaves() throws Exception {
    InputStream raw = getClass().getClassLoader().getResourceAsStream("v2.1.zip");
    Assumptions.assumeTrue(raw != null, "Skipping: v2.1.zip not on classpath");
    try (InputStream in = raw) {
      List<Folder> roots = TCK.runTCK(in);
      List<TckLeafCase> leaves =
          TckFolders.collectLeaves(roots).stream()
              .filter(
                  c -> {
                    String path = c.displayPath();
                    // Random: VTL 2.1 does not specify the PRNG; TCK pins opaque reference values.
                    if (path.contains("Random")) {
                      return false;
                    }
                    return path.contains("Logarithm")
                        || path.contains("Modulo")
                        || path.contains("Rounding")
                        || path.contains("Truncation");
                  })
              .toList();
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
