package fr.insee.vtl.engine.semantics.time;

import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.InMemoryDataset;
import fr.insee.vtl.model.Structured;
import fr.insee.vtl.model.time.SdmxTimePeriods;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import org.threeten.extra.Interval;

/**
 * Mechanical fill of missing time points ({@code fill_time_series}). Period math lives in {@link
 * SdmxTimePeriods}; this class only walks rows and emits a dense series.
 */
final class TimeSeriesFiller {

  private TimeSeriesFiller() {}

  enum Mode {
    SINGLE,
    ALL
  }

  static Dataset fill(Dataset dataset, Structured.Component timeColumn, Mode mode) {
    String timeName = timeColumn.getName();
    List<String> seriesKeys =
        dataset.getIdentifiers().stream()
            .map(Structured.Component::getName)
            .filter(name -> !name.equals(timeName))
            .toList();

    Map<List<Object>, Map<String, TreeMap<Instant, Map<String, Object>>>> bySeries =
        new LinkedHashMap<>();
    Map<String, Interval> globalSample = new HashMap<>();
    Instant overallMinStart = null;
    Instant overallMaxEnd = null;

    for (Map<String, Object> row : dataset.getDataAsMap()) {
      Object timeRaw = row.get(timeName);
      Interval period = TimeValues.toPeriod(timeRaw, timeColumn.getType());
      if (period == null) {
        continue;
      }
      String freq = TimeValues.frequencyOf(timeColumn.getType(), period);
      Interval aligned = SdmxTimePeriods.align(period, freq);
      List<Object> key = seriesKeys.stream().map(row::get).toList();
      bySeries
          .computeIfAbsent(key, k -> new LinkedHashMap<>())
          .computeIfAbsent(freq, f -> new TreeMap<>())
          .put(aligned.getStart(), new LinkedHashMap<>(row));

      globalSample.putIfAbsent(freq, aligned);
      if (overallMinStart == null || aligned.getStart().isBefore(overallMinStart)) {
        overallMinStart = aligned.getStart();
      }
      if (overallMaxEnd == null || aligned.getEnd().isAfter(overallMaxEnd)) {
        overallMaxEnd = aligned.getEnd();
      }
    }

    List<Map<String, Object>> out = new ArrayList<>();
    for (Map.Entry<List<Object>, Map<String, TreeMap<Instant, Map<String, Object>>>> series :
        bySeries.entrySet()) {
      List<Object> key = series.getKey();
      for (Map.Entry<String, TreeMap<Instant, Map<String, Object>>> freqEntry :
          series.getValue().entrySet()) {
        String freq = freqEntry.getKey();
        TreeMap<Instant, Map<String, Object>> points = freqEntry.getValue();
        if (points.isEmpty()) {
          continue;
        }
        Interval sample = globalSample.get(freq);
        Interval min;
        Interval max;
        if (mode == Mode.ALL) {
          min =
              SdmxTimePeriods.align(
                  Interval.of(overallMinStart, overallMinStart.plusSeconds(1)), freq);
          Instant lastCovered = overallMaxEnd.minusSeconds(1);
          max = SdmxTimePeriods.align(Interval.of(lastCovered, lastCovered.plusSeconds(1)), freq);
        } else {
          min =
              points.values().stream()
                  .map(r -> TimeValues.toPeriod(r.get(timeName), timeColumn.getType()))
                  .filter(Objects::nonNull)
                  .map(p -> SdmxTimePeriods.align(p, freq))
                  .min(Comparator.comparing(Interval::getStart))
                  .orElseThrow();
          max =
              points.values().stream()
                  .map(r -> TimeValues.toPeriod(r.get(timeName), timeColumn.getType()))
                  .filter(Objects::nonNull)
                  .map(p -> SdmxTimePeriods.align(p, freq))
                  .max(Comparator.comparing(Interval::getStart))
                  .orElseThrow();
        }
        for (Interval slot : SdmxTimePeriods.sequence(min, max, sample)) {
          Map<String, Object> existing = points.get(slot.getStart());
          if (existing != null) {
            out.add(existing);
          } else {
            Map<String, Object> filled = new LinkedHashMap<>();
            for (int i = 0; i < seriesKeys.size(); i++) {
              filled.put(seriesKeys.get(i), key.get(i));
            }
            filled.put(timeName, TimeValues.materializeTime(slot, timeColumn.getType()));
            for (Structured.Component measure : dataset.getMeasures()) {
              filled.put(measure.getName(), null);
            }
            for (Structured.Component component : dataset.getDataStructure().values()) {
              if (component.isAttribute()) {
                filled.putIfAbsent(component.getName(), null);
              }
            }
            out.add(filled);
          }
        }
      }
    }

    List<Dataset.DataPoint> dataPoints = new ArrayList<>();
    for (Map<String, Object> row : out) {
      dataPoints.add(new Dataset.DataPoint(dataset.getDataStructure(), row));
    }
    return InMemoryDataset.ofDataPoints(dataPoints, dataset.getDataStructure());
  }
}
