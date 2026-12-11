package fr.insee.vtl.engine.semantics.time;

import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.InMemoryDataset;
import fr.insee.vtl.model.Structured;
import fr.insee.vtl.model.time.SdmxTimePeriods;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.threeten.extra.Interval;

/**
 * Dataset {@code timeshift}: move each time identifier by {@code n} periods of its own frequency.
 * Avoids typed Spark UDF overloads that break when TIME cells hold {@link Interval} ranges.
 */
final class TimeShifter {

  private TimeShifter() {}

  static Dataset shift(Dataset dataset, Structured.Component timeColumn, long offset) {
    String timeName = timeColumn.getName();
    Class<?> timeType = timeColumn.getType();
    List<Map<String, Object>> out = new ArrayList<>();
    for (Map<String, Object> row : dataset.getDataAsMap()) {
      Map<String, Object> copy = new LinkedHashMap<>(row);
      Interval period = TimeValues.toPeriod(row.get(timeName), timeType);
      if (period != null) {
        String freq = TimeValues.frequencyOf(timeType, period);
        Interval aligned = SdmxTimePeriods.align(period, freq);
        Interval shifted = SdmxTimePeriods.shift(aligned, offset);
        copy.put(timeName, TimeValues.materializeTime(shifted, timeType));
      }
      out.add(copy);
    }
    List<Dataset.DataPoint> points = new ArrayList<>();
    for (Map<String, Object> row : out) {
      points.add(new Dataset.DataPoint(dataset.getDataStructure(), row));
    }
    return InMemoryDataset.ofDataPoints(points, dataset.getDataStructure());
  }
}
