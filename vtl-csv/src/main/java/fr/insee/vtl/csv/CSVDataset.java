package fr.insee.vtl.csv;

import fr.insee.vtl.model.Dataset;
import java.io.IOException;
import java.io.Reader;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.supercsv.cellprocessor.Optional;
import org.supercsv.cellprocessor.ParseBool;
import org.supercsv.cellprocessor.ParseDouble;
import org.supercsv.cellprocessor.ift.CellProcessor;
import org.supercsv.io.CsvMapReader;
import org.supercsv.prefs.CsvPreference;
import org.threeten.extra.Interval;
import org.threeten.extra.PeriodDuration;

/** In-memory {@link fr.insee.vtl.model.Dataset} loaded from a CSV reader and a known structure. */
public class CSVDataset implements Dataset {

  private final DataStructure structure;
  private final CsvMapReader csvReader;

  /** CSV header as written in the file (column order may differ from JSON structure order). */
  private final String[] csvHeader;

  private ArrayList<DataPoint> data;

  public CSVDataset(DataStructure structure, Reader csv) throws IOException {
    this(structure, csv, CsvPreference.EXCEL_NORTH_EUROPE_PREFERENCE);
  }

  public CSVDataset(DataStructure structure, Reader csv, CsvPreference csvPreference)
      throws IOException {
    this.structure = structure;
    this.csvReader = new CsvMapReader(csv, csvPreference);
    this.csvHeader = this.csvReader.getHeader(true);
    if (!this.structure.keySet().containsAll(List.of(this.csvHeader))) {
      throw new RuntimeException("missing columns in CSV");
    }
  }

  private CellProcessor[] getProcessors(String[] header) {
    List<CellProcessor> processors = new ArrayList<>();
    for (String name : header) {
      processors.add(getProcessor(this.structure.get(name).getType()));
    }
    return processors.toArray(new CellProcessor[] {});
  }

  private CellProcessor getProcessor(Class<?> type) {
    if (String.class.equals(type)) {
      return new Optional();
    } else if (Long.class.equals(type)) {
      return new Optional(new ParseLongLenient());
    } else if (Double.class.equals(type)) {
      return new Optional(new ParseDouble());
    } else if (Boolean.class.equals(type)) {
      return new Optional(new ParseBool());
    } else if (Instant.class.equals(type)) {
      return new Optional(new ParseInstant());
    } else if (LocalDate.class.equals(type)) {
      return new Optional(new ParseLocalDate());
    } else if (Interval.class.equals(type)) {
      return new Optional(new ParseInterval());
    } else if (PeriodDuration.class.equals(type)) {
      return new Optional(new ParsePeriodDuration());
    } else if (OffsetDateTime.class.equals(type)) {
      return new Optional(new ParseOffsetDateTime());
    } else {
      throw new UnsupportedOperationException("unsupported type " + type);
    }
  }

  @Override
  public List<DataPoint> getDataPoints() {
    if (this.data == null) {
      this.data = new ArrayList<>();
      try {
        var processors = getProcessors(this.csvHeader);
        Map<String, Object> datum;
        while ((datum = this.csvReader.read(this.csvHeader, processors)) != null) {
          this.data.add(new DataPoint(this.structure, datum));
        }
      } catch (IOException e) {
        // TODO: Improve.
        throw new RuntimeException(e);
      }
    }
    return this.data;
  }

  @Override
  public DataStructure getDataStructure() {
    return this.structure;
  }
}
