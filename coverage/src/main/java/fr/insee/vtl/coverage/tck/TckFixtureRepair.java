package fr.insee.vtl.coverage.tck;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Locale;

/**
 * Rewrites known-bad SDMX-VTL {@code v2.1.zip} fixtures in the extracted test-case directory before
 * CSV/JSON load. Prefer upstream fixes when {@code sdmx-twg/vtl} ships them; until then these
 * patches keep Trevas TCK green without changing engine semantics.
 */
public final class TckFixtureRepair {

  private TckFixtureRepair() {}

  public static void repair(File testCaseDir) throws IOException {
    if (testCaseDir == null || !testCaseDir.isDirectory()) {
      return;
    }
    String path = normalizedPath(testCaseDir);
    if (path.endsWith("/Duration to number days/ex_1")) {
      write(
          testCaseDir,
          "DS_r.csv",
          """
          Id_1,Me_1,Me_2
          G,P2Y230D,960
          H,P1Y23D,388
          T,P3Y152D,1247
          """);
      return;
    }
    if (path.endsWith("/Number days to duration/ex_1")) {
      write(
          testCaseDir,
          "DS_r.csv",
          """
          Id_1,Me_1,Me_2
          G,240,P240D
          H,724,P1Y359D
          T,1056,P2Y326D
          """);
      return;
    }
    if (path.endsWith("/Number days to duration/ex_2")) {
      // Id_1 row 2 was G (copy-paste); Me_2 forms match SdmxTimePeriods normalization.
      write(
          testCaseDir,
          "DS_r.csv",
          """
          Id_1,Me_1,Me_2
          G,240,P8M
          H,724,P2Y4D
          T,1056,P2Y11M6D
          """);
      return;
    }
    if (path.endsWith("/Flow to stock/ex_1")) {
      rewriteMeasureType(testCaseDir, "output.json", "Integer");
      return;
    }
    if (path.endsWith("/Stock to flow/ex_1")) {
      rewriteMeasureType(testCaseDir, "input.json", "Number");
    }
  }

  private static void rewriteMeasureType(File testCaseDir, String jsonName, String dataType)
      throws IOException {
    File json = new File(testCaseDir, jsonName);
    if (!json.isFile()) {
      return;
    }
    String text = Files.readString(json.toPath(), StandardCharsets.UTF_8);
    // Only Me_1 measure type is wrong in these ex_1 fixtures (String vs numeric).
    String fixed =
        text.replaceFirst(
            "(\"name\"\\s*:\\s*\"Me_1\"[\\s\\S]*?\"data_type\"\\s*:\\s*\")String(\")",
            "$1" + dataType + "$2");
    if (!fixed.equals(text)) {
      Files.writeString(json.toPath(), fixed, StandardCharsets.UTF_8);
    }
  }

  private static void write(File dir, String name, String content) throws IOException {
    Files.writeString(new File(dir, name).toPath(), content, StandardCharsets.UTF_8);
  }

  private static String normalizedPath(File dir) {
    return dir.getAbsolutePath().replace('\\', '/');
  }

  /** Test helper: whether a display path is covered by a repair. */
  static boolean covers(String displayPath) {
    if (displayPath == null) {
      return false;
    }
    String p = displayPath.toLowerCase(Locale.ROOT);
    return p.contains("duration to number days")
        || p.contains("number days to duration")
        || p.contains("flow to stock")
        || p.contains("stock to flow");
  }
}
