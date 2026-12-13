package fr.insee.vtl.csv;

import fr.insee.vtl.model.time.SdmxTimePeriods;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import org.supercsv.cellprocessor.CellProcessorAdaptor;
import org.supercsv.cellprocessor.ift.CellProcessor;
import org.supercsv.cellprocessor.ift.StringCellProcessor;
import org.supercsv.exception.SuperCsvCellProcessorException;
import org.supercsv.util.CsvContext;
import org.threeten.extra.Interval;

/**
 * Parses VTL TIME cells. Prefer {@link OffsetDateTime}; keep SDMX period-range lexical forms as
 * {@link Interval} (TCK fill_time_series fixtures).
 */
public class ParseOffsetDateTime extends CellProcessorAdaptor implements StringCellProcessor {

  public ParseOffsetDateTime() {
    super();
  }

  public ParseOffsetDateTime(CellProcessor next) {
    super(next);
  }

  @Override
  public <T> T execute(Object value, CsvContext context) {
    validateInputNotNull(value, context);
    String raw = value.toString().trim();
    try {
      return next.execute(parse(raw), context);
    } catch (RuntimeException e) {
      throw new SuperCsvCellProcessorException(
          String.format("'%s' could not be parsed as Time", raw), context, this, e);
    }
  }

  static Object parse(String raw) {
    try {
      return OffsetDateTime.parse(raw);
    } catch (RuntimeException ignored) {
      // fall through
    }
    try {
      return Instant.parse(raw).atOffset(ZoneOffset.UTC);
    } catch (RuntimeException ignored) {
      // fall through
    }
    try {
      return LocalDate.parse(raw).atStartOfDay().atOffset(ZoneOffset.UTC);
    } catch (RuntimeException ignored) {
      // fall through
    }
    Interval period = SdmxTimePeriods.tryParse(raw);
    if (period != null) {
      return period;
    }
    // Keep lexical form for fill_time_series period ranges if still unrecognized.
    return raw;
  }
}
