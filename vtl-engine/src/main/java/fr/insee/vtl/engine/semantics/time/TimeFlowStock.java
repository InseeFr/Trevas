package fr.insee.vtl.engine.semantics.time;

import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.InMemoryDataset;
import fr.insee.vtl.model.Structured;
import fr.insee.vtl.model.time.SdmxTimePeriods;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.threeten.extra.Interval;

/**
 * {@code flow_to_stock} / {@code stock_to_flow}: cumulative / first-difference along each series,
 * partitioned by non-time identifiers and by time frequency (annual vs quarterly, …).
 */
final class TimeFlowStock {

  private TimeFlowStock() {}

  static Dataset flowToStock(Dataset dataset, Structured.Component timeColumn) {
    return transform(dataset, timeColumn, true);
  }

  static Dataset stockToFlow(Dataset dataset, Structured.Component timeColumn) {
    return transform(dataset, timeColumn, false);
  }

  private static Dataset transform(
      Dataset dataset, Structured.Component timeColumn, boolean flowToStock) {
    String timeName = timeColumn.getName();
    Class<?> timeType = timeColumn.getType();
    List<String> seriesKeys =
        dataset.getIdentifiers().stream()
            .map(Structured.Component::getName)
            .filter(name -> !name.equals(timeName))
            .toList();
    List<Structured.Component> measures = dataset.getMeasures();

    Map<List<Object>, Map<String, TreeMap<Instant, Map<String, Object>>>> bySeries =
        new LinkedHashMap<>();
    for (Map<String, Object> row : dataset.getDataAsMap()) {
      Interval period = TimeValues.toPeriod(row.get(timeName), timeType);
      if (period == null) {
        continue;
      }
      String freq = TimeValues.frequencyOf(timeType, period);
      Interval aligned = SdmxTimePeriods.align(period, freq);
      List<Object> key = seriesKeys.stream().map(row::get).toList();
      bySeries
          .computeIfAbsent(key, k -> new LinkedHashMap<>())
          .computeIfAbsent(freq, f -> new TreeMap<>())
          .put(aligned.getStart(), new LinkedHashMap<>(row));
    }

    List<Map<String, Object>> out = new ArrayList<>();
    for (Map<String, TreeMap<Instant, Map<String, Object>>> freqs : bySeries.values()) {
      for (TreeMap<Instant, Map<String, Object>> points : freqs.values()) {
        Map<String, Number> running = new LinkedHashMap<>();
        Map<String, Number> previous = new LinkedHashMap<>();
        for (Map<String, Object> row : points.values()) {
          Map<String, Object> copy = new LinkedHashMap<>(row);
          for (Structured.Component measure : measures) {
            String name = measure.getName();
            Number current = asNumber(row.get(name));
            if (current == null && row.get(name) != null) {
              continue;
            }
            if (flowToStock) {
              Number sum = add(running.get(name), current);
              running.put(name, sum);
              copy.put(name, coerce(sum, measure.getType()));
            } else {
              Number prev = previous.get(name);
              Number delta = prev == null ? current : subtract(current, prev);
              previous.put(name, current);
              copy.put(name, coerce(delta, measure.getType()));
            }
          }
          out.add(copy);
        }
      }
    }

    List<Dataset.DataPoint> points = new ArrayList<>();
    for (Map<String, Object> row : out) {
      points.add(new Dataset.DataPoint(dataset.getDataStructure(), row));
    }
    return InMemoryDataset.ofDataPoints(points, dataset.getDataStructure());
  }

  private static Number asNumber(Object value) {
    if (value == null) {
      return null;
    }
    if (value instanceof Number number) {
      return number;
    }
    if (value instanceof String s) {
      try {
        if (s.contains(".") || s.contains("e") || s.contains("E")) {
          return Double.parseDouble(s);
        }
        return Long.parseLong(s);
      } catch (NumberFormatException e) {
        return null;
      }
    }
    return null;
  }

  private static Number add(Number left, Number right) {
    if (right == null) {
      return left;
    }
    if (left == null) {
      return right;
    }
    if (left instanceof Double || right instanceof Double) {
      return left.doubleValue() + right.doubleValue();
    }
    return left.longValue() + right.longValue();
  }

  private static Number subtract(Number left, Number right) {
    if (left == null) {
      return null;
    }
    if (right == null) {
      return left;
    }
    if (left instanceof Double || right instanceof Double) {
      return left.doubleValue() - right.doubleValue();
    }
    return left.longValue() - right.longValue();
  }

  private static Object coerce(Number value, Class<?> type) {
    if (value == null) {
      return null;
    }
    if (Double.class.equals(type) || double.class.equals(type)) {
      return value.doubleValue();
    }
    if (String.class.equals(type)) {
      // TCK sometimes declares numeric measures as String; keep a numeric payload.
      return value instanceof Double ? value.doubleValue() : value.longValue();
    }
    return value.longValue();
  }
}
