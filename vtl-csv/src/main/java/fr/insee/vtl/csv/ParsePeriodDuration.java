package fr.insee.vtl.csv;

import fr.insee.vtl.model.time.SdmxTimePeriods;
import org.supercsv.cellprocessor.CellProcessorAdaptor;
import org.supercsv.cellprocessor.ift.CellProcessor;
import org.supercsv.cellprocessor.ift.StringCellProcessor;
import org.supercsv.exception.SuperCsvCellProcessorException;
import org.supercsv.util.CsvContext;
import org.threeten.extra.PeriodDuration;

/**
 * Parses ISO-8601 durations or SDMX indicator codes ({@code A}/{@code Q}/…) into {@link
 * PeriodDuration}.
 */
public class ParsePeriodDuration extends CellProcessorAdaptor implements StringCellProcessor {

  public ParsePeriodDuration() {
    super();
  }

  public ParsePeriodDuration(CellProcessor next) {
    super(next);
  }

  @Override
  public <T> T execute(Object value, CsvContext context) {
    validateInputNotNull(value, context);
    try {
      PeriodDuration duration = SdmxTimePeriods.parseDuration(value.toString());
      return next.execute(duration, context);
    } catch (RuntimeException e) {
      throw new SuperCsvCellProcessorException(
          String.format("'%s' could not be parsed as a Duration", value), context, this, e);
    }
  }
}
