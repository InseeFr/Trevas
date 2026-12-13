package fr.insee.vtl.csv;

import fr.insee.vtl.model.time.SdmxTimePeriods;
import org.supercsv.cellprocessor.CellProcessorAdaptor;
import org.supercsv.cellprocessor.ift.CellProcessor;
import org.supercsv.cellprocessor.ift.StringCellProcessor;
import org.supercsv.exception.SuperCsvCellProcessorException;
import org.supercsv.util.CsvContext;
import org.threeten.extra.Interval;

/** Parses ISO or SDMX time-period codes into {@link Interval}. */
public class ParseInterval extends CellProcessorAdaptor implements StringCellProcessor {

  public ParseInterval() {
    super();
  }

  public ParseInterval(CellProcessor next) {
    super(next);
  }

  @Override
  public <T> T execute(Object value, CsvContext context) {
    validateInputNotNull(value, context);
    try {
      Interval interval = SdmxTimePeriods.parse(value.toString());
      return next.execute(interval, context);
    } catch (RuntimeException e) {
      throw new SuperCsvCellProcessorException(
          String.format("'%s' could not be parsed as a TimePeriod/Interval", value),
          context,
          this,
          e);
    }
  }
}
