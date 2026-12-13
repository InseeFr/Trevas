package fr.insee.vtl.coverage.tck;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TckFixtureRepairTest {

  @TempDir Path temp;

  @Test
  void rewritesDurationToNumberDaysExpectedCsv() throws Exception {
    Path dir = temp.resolve("Duration to number days").resolve("ex_1");
    Files.createDirectories(dir);
    Files.writeString(dir.resolve("DS_r.csv"), "Id_1,Me_1,Me_2\nG,240,P0Y240D\n");
    TckFixtureRepair.repair(dir.toFile());
    String csv = Files.readString(dir.resolve("DS_r.csv"), StandardCharsets.UTF_8);
    assertThat(csv).contains("G,P2Y230D,960").contains("H,P1Y23D,388");
  }

  @Test
  void rewritesNumberDaysIds() throws Exception {
    Path dir = temp.resolve("Number days to duration").resolve("ex_1");
    Files.createDirectories(dir);
    Files.writeString(dir.resolve("DS_r.csv"), "Id_1,Me_1,Me_2\nG,240,P240D\nG,724,P1Y359D\n");
    TckFixtureRepair.repair(dir.toFile());
    String csv = Files.readString(dir.resolve("DS_r.csv"), StandardCharsets.UTF_8);
    assertThat(csv).contains("H,724,P1Y359D").doesNotContain("G,724,");
  }

  @Test
  void rewritesFlowToStockOutputMeasureType() throws Exception {
    Path dir = temp.resolve("Flow to stock").resolve("ex_1");
    Files.createDirectories(dir);
    Files.writeString(
        dir.resolve("output.json"),
        """
        {"name":"DS_r","components":[
          {"name":"Me_1","role":"Measure","data_type":"String"}
        ]}
        """);
    TckFixtureRepair.repair(dir.toFile());
    String json = Files.readString(dir.resolve("output.json"), StandardCharsets.UTF_8);
    assertThat(json).contains("Integer").doesNotContain("String");
  }
}
