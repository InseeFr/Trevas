package fr.insee.vtl.engine.processors.analytic;

import fr.insee.vtl.model.Analytics.DataPointWindow;
import fr.insee.vtl.model.Analytics.Function;
import fr.insee.vtl.model.Analytics.Order;
import fr.insee.vtl.model.Analytics.RangeWindow;
import fr.insee.vtl.model.Analytics.WindowSpec;
import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.InMemoryDataset;
import fr.insee.vtl.model.Structured.Component;
import fr.insee.vtl.model.Structured.DataPoint;
import fr.insee.vtl.model.Structured.DataStructure;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Mechanical in-memory window analytics. Callers (VTL layer) already resolved partition / order /
 * frame / function; this class only evaluates windows over {@link Dataset} rows.
 */
public final class InMemoryAnalyticEngine {

  private InMemoryAnalyticEngine() {}

  public static Dataset simple(
      Dataset dataset,
      String targetColumn,
      Function function,
      String sourceColumn,
      List<String> partitionBy,
      Map<String, Order> orderBy,
      WindowSpec window) {
    Class<?> resultType =
        resultType(function, dataset.getDataStructure().get(sourceColumn).getType());
    return evaluate(
        dataset,
        targetColumn,
        resultType,
        partitionBy,
        orderBy,
        (partition, index) -> {
          int[] frame = frameBounds(partition, index, orderBy, window);
          return aggregate(function, partition, sourceColumn, resultType, frame[0], frame[1]);
        });
  }

  public static Dataset leadOrLag(
      Dataset dataset,
      String targetColumn,
      Function function,
      String sourceColumn,
      int offset,
      List<String> partitionBy,
      Map<String, Order> orderBy) {
    Class<?> sourceType = dataset.getDataStructure().get(sourceColumn).getType();
    int signed = function == Function.LAG ? -offset : offset;
    return evaluate(
        dataset,
        targetColumn,
        sourceType,
        partitionBy,
        orderBy,
        (partition, index) -> {
          int at = index + signed;
          if (at < 0 || at >= partition.size()) {
            return null;
          }
          return partition.get(at).get(sourceColumn);
        });
  }

  public static Dataset ratioToReport(
      Dataset dataset, String targetColumn, String sourceColumn, List<String> partitionBy) {
    return evaluate(
        dataset,
        targetColumn,
        Double.class,
        partitionBy,
        Map.of(),
        (partition, index) -> {
          double total = 0d;
          for (DataPoint dp : partition) {
            Double v = toDouble(dp.get(sourceColumn));
            if (v != null) {
              total += v;
            }
          }
          Double current = toDouble(partition.get(index).get(sourceColumn));
          if (current == null || total == 0d) {
            return null;
          }
          return current / total;
        });
  }

  public static Dataset rank(
      Dataset dataset, String targetColumn, List<String> partitionBy, Map<String, Order> orderBy) {
    return evaluate(
        dataset,
        targetColumn,
        Long.class,
        partitionBy,
        orderBy,
        (partition, index) -> {
          if (orderBy == null || orderBy.isEmpty()) {
            throw new IllegalArgumentException("rank requires order by");
          }
          Comparator<DataPoint> cmp = orderComparator(orderBy);
          DataPoint current = partition.get(index);
          // Standard RANK: 1 + number of rows strictly before in order.
          long rank = 1L;
          for (int i = 0; i < partition.size(); i++) {
            if (cmp.compare(partition.get(i), current) < 0) {
              rank++;
            }
          }
          return rank;
        });
  }

  @FunctionalInterface
  private interface RowEvaluator {
    Object apply(List<DataPoint> partition, int indexInPartition);
  }

  private static Dataset evaluate(
      Dataset dataset,
      String targetColumn,
      Class<?> resultType,
      List<String> partitionBy,
      Map<String, Order> orderBy,
      RowEvaluator evaluator) {
    DataStructure input = dataset.getDataStructure();
    DataStructure output = withColumn(input, targetColumn, resultType);

    List<String> partitions = partitionBy == null ? List.of() : partitionBy;
    Map<String, Order> orders = orderBy == null ? Map.of() : orderBy;

    Map<List<Object>, List<IndexedPoint>> groups = new LinkedHashMap<>();
    List<DataPoint> sourcePoints = dataset.getDataPoints();
    for (int i = 0; i < sourcePoints.size(); i++) {
      DataPoint dp = sourcePoints.get(i);
      List<Object> key = partitionKey(dp, partitions);
      groups.computeIfAbsent(key, k -> new ArrayList<>()).add(new IndexedPoint(i, dp));
    }

    Object[] results = new Object[sourcePoints.size()];
    for (List<IndexedPoint> group : groups.values()) {
      List<DataPoint> ordered = new ArrayList<>(group.size());
      List<Integer> originalIndexes = new ArrayList<>(group.size());
      group.stream()
          .sorted(groupOrder(orders))
          .forEach(
              ip -> {
                ordered.add(ip.point());
                originalIndexes.add(ip.index());
              });
      for (int local = 0; local < ordered.size(); local++) {
        results[originalIndexes.get(local)] = evaluator.apply(ordered, local);
      }
    }

    List<DataPoint> outPoints = new ArrayList<>(sourcePoints.size());
    for (int i = 0; i < sourcePoints.size(); i++) {
      Map<String, Object> values = new LinkedHashMap<>();
      DataPoint src = sourcePoints.get(i);
      for (String name : input.keySet()) {
        values.put(name, src.get(name));
      }
      values.put(targetColumn, results[i]);
      outPoints.add(new DataPoint(output, values));
    }
    // Preserve evaluation order of the engine: re-emit in the ordered-within-partition sequence
    // used by Spark analytic tests (partition then order). Build a stable output order.
    List<DataPoint> orderedOut = new ArrayList<>(outPoints.size());
    for (List<IndexedPoint> group : groups.values()) {
      group.stream()
          .sorted(groupOrder(orders))
          .forEach(ip -> orderedOut.add(outPoints.get(ip.index())));
    }
    return InMemoryDataset.ofDataPoints(orderedOut, output);
  }

  private static Comparator<IndexedPoint> groupOrder(Map<String, Order> orderBy) {
    Comparator<DataPoint> pointCmp = orderComparator(orderBy);
    return (a, b) -> {
      int c = pointCmp.compare(a.point(), b.point());
      return c != 0 ? c : Integer.compare(a.index(), b.index());
    };
  }

  private static Comparator<DataPoint> orderComparator(Map<String, Order> orderBy) {
    if (orderBy == null || orderBy.isEmpty()) {
      return (a, b) -> 0;
    }
    return (left, right) -> {
      for (Map.Entry<String, Order> e : orderBy.entrySet()) {
        Object lv = left.get(e.getKey());
        Object rv = right.get(e.getKey());
        int cmp = compareValues(lv, rv);
        if (cmp != 0) {
          return e.getValue() == Order.DESC ? -cmp : cmp;
        }
      }
      return 0;
    };
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static int compareValues(Object left, Object right) {
    if (Objects.equals(left, right)) {
      return 0;
    }
    if (left == null) {
      return -1;
    }
    if (right == null) {
      return 1;
    }
    if (left instanceof Comparable cl && left.getClass().equals(right.getClass())) {
      return cl.compareTo(right);
    }
    return left.toString().compareTo(right.toString());
  }

  private static int[] frameBounds(
      List<DataPoint> partition, int index, Map<String, Order> orderBy, WindowSpec window) {
    int size = partition.size();
    if (window == null) {
      if (orderBy == null || orderBy.isEmpty()) {
        return new int[] {0, size - 1};
      }
      // Spark default with ORDER BY: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
      return new int[] {0, index};
    }
    if (window instanceof DataPointWindow) {
      long lower = window.getLower();
      long upper = window.getUpper();
      int start = clamp(index - toPrecedingOffset(lower), 0, size - 1);
      int end = clamp(index + toFollowingOffset(upper), 0, size - 1);
      if (lower == Long.MIN_VALUE) {
        start = 0;
      }
      if (upper == Long.MAX_VALUE) {
        end = size - 1;
      }
      if (start > end) {
        return new int[] {index, index - 1}; // empty
      }
      return new int[] {start, end};
    }
    if (window instanceof RangeWindow) {
      return rangeFrameBounds(partition, index, orderBy, window);
    }
    return new int[] {0, size - 1};
  }

  /**
   * AnalyticExecutor stores PRECEDING distance as a positive long (and CURRENT as 0). Spark PE uses
   * {@code rowsBetween(-lower, upper)}.
   */
  private static long toPrecedingOffset(long lower) {
    if (lower == Long.MIN_VALUE) {
      return Long.MAX_VALUE;
    }
    return Math.abs(lower);
  }

  private static long toFollowingOffset(long upper) {
    if (upper == Long.MAX_VALUE) {
      return Long.MAX_VALUE;
    }
    return Math.abs(upper);
  }

  private static int[] rangeFrameBounds(
      List<DataPoint> partition, int index, Map<String, Order> orderBy, WindowSpec window) {
    if (orderBy == null || orderBy.isEmpty()) {
      return new int[] {0, partition.size() - 1};
    }
    String orderCol = orderBy.keySet().iterator().next();
    Double current = toDouble(partition.get(index).get(orderCol));
    if (current == null) {
      return new int[] {index, index};
    }
    long lower = window.getLower();
    long upper = window.getUpper();
    double min = lower == Long.MIN_VALUE ? Double.NEGATIVE_INFINITY : current - Math.abs(lower);
    double max = upper == Long.MAX_VALUE ? Double.POSITIVE_INFINITY : current + Math.abs(upper);
    int start = partition.size();
    int end = -1;
    for (int i = 0; i < partition.size(); i++) {
      Double v = toDouble(partition.get(i).get(orderCol));
      if (v == null) {
        continue;
      }
      if (v >= min && v <= max) {
        start = Math.min(start, i);
        end = Math.max(end, i);
      }
    }
    if (end < start) {
      return new int[] {index, index - 1};
    }
    return new int[] {start, end};
  }

  private static Object aggregate(
      Function function,
      List<DataPoint> partition,
      String sourceColumn,
      Class<?> resultType,
      int start,
      int end) {
    if (start > end) {
      return null;
    }
    return switch (function) {
      case COUNT -> {
        long count = 0;
        for (int i = start; i <= end; i++) {
          if (partition.get(i).get(sourceColumn) != null) {
            count++;
          }
        }
        yield count;
      }
      case SUM -> sum(partition, sourceColumn, resultType, start, end);
      case AVG -> avg(partition, sourceColumn, start, end);
      case MIN -> minMax(partition, sourceColumn, start, end, true);
      case MAX -> minMax(partition, sourceColumn, start, end, false);
      case MEDIAN -> median(partition, sourceColumn, start, end);
      case STDDEV_POP -> stddev(partition, sourceColumn, start, end, false);
      case STDDEV_SAMP -> stddev(partition, sourceColumn, start, end, true);
      case VAR_POP -> variance(partition, sourceColumn, start, end, false);
      case VAR_SAMP -> variance(partition, sourceColumn, start, end, true);
      case FIRST_VALUE -> {
        for (int i = start; i <= end; i++) {
          Object v = partition.get(i).get(sourceColumn);
          if (v != null) {
            yield v;
          }
        }
        yield null;
      }
      case LAST_VALUE -> {
        for (int i = end; i >= start; i--) {
          Object v = partition.get(i).get(sourceColumn);
          if (v != null) {
            yield v;
          }
        }
        yield null;
      }
      default ->
          throw new UnsupportedOperationException("unsupported analytic function " + function);
    };
  }

  private static Object sum(
      List<DataPoint> partition, String col, Class<?> resultType, int start, int end) {
    double sum = 0d;
    boolean any = false;
    for (int i = start; i <= end; i++) {
      Double v = toDouble(partition.get(i).get(col));
      if (v != null) {
        sum += v;
        any = true;
      }
    }
    if (!any) {
      return null;
    }
    return resultType == Long.class ? (long) sum : sum;
  }

  private static Double avg(List<DataPoint> partition, String col, int start, int end) {
    double sum = 0d;
    long n = 0;
    for (int i = start; i <= end; i++) {
      Double v = toDouble(partition.get(i).get(col));
      if (v != null) {
        sum += v;
        n++;
      }
    }
    return n == 0 ? null : sum / n;
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static Object minMax(
      List<DataPoint> partition, String col, int start, int end, boolean min) {
    Object best = null;
    for (int i = start; i <= end; i++) {
      Object v = partition.get(i).get(col);
      if (v == null) {
        continue;
      }
      if (best == null) {
        best = v;
      } else if (v instanceof Comparable cv && best.getClass().equals(v.getClass())) {
        int cmp = cv.compareTo(best);
        if (min ? cmp < 0 : cmp > 0) {
          best = v;
        }
      }
    }
    return best;
  }

  private static Double median(List<DataPoint> partition, String col, int start, int end) {
    List<Double> values = new ArrayList<>();
    for (int i = start; i <= end; i++) {
      Double v = toDouble(partition.get(i).get(col));
      if (v != null) {
        values.add(v);
      }
    }
    if (values.isEmpty()) {
      return null;
    }
    values.sort(Double::compareTo);
    int n = values.size();
    if (n % 2 == 1) {
      return values.get(n / 2);
    }
    return (values.get(n / 2 - 1) + values.get(n / 2)) / 2d;
  }

  private static Double variance(
      List<DataPoint> partition, String col, int start, int end, boolean sample) {
    List<Double> values = new ArrayList<>();
    for (int i = start; i <= end; i++) {
      Double v = toDouble(partition.get(i).get(col));
      if (v != null) {
        values.add(v);
      }
    }
    int n = values.size();
    int denom = sample ? n - 1 : n;
    if (denom <= 0) {
      return null;
    }
    double mean = values.stream().mapToDouble(Double::doubleValue).average().orElse(0d);
    double sumSq = 0d;
    for (double v : values) {
      double d = v - mean;
      sumSq += d * d;
    }
    return sumSq / denom;
  }

  private static Double stddev(
      List<DataPoint> partition, String col, int start, int end, boolean sample) {
    Double var = variance(partition, col, start, end, sample);
    return var == null ? null : Math.sqrt(var);
  }

  private static Class<?> resultType(Function function, Class<?> sourceType) {
    return switch (function) {
      case COUNT, RANK -> Long.class;
      case AVG, MEDIAN, STDDEV_POP, STDDEV_SAMP, VAR_POP, VAR_SAMP, RATIO_TO_REPORT -> Double.class;
      case SUM ->
          sourceType == Long.class || sourceType == Integer.class ? Long.class : Double.class;
      default -> sourceType;
    };
  }

  private static DataStructure withColumn(DataStructure input, String name, Class<?> type) {
    Map<String, Component> components = new LinkedHashMap<>();
    for (Component component : input.values()) {
      components.put(component.getName(), component);
    }
    components.put(name, new Component(name, type, Dataset.Role.MEASURE, true));
    return new DataStructure(components.values());
  }

  private static List<Object> partitionKey(DataPoint dp, List<String> partitionBy) {
    List<Object> key = new ArrayList<>(partitionBy.size());
    for (String col : partitionBy) {
      key.add(dp.get(col));
    }
    return key;
  }

  private static int clamp(long value, int min, int max) {
    if (value < min) {
      return min;
    }
    if (value > max) {
      return max;
    }
    return (int) value;
  }

  private static Double toDouble(Object value) {
    if (value == null) {
      return null;
    }
    if (value instanceof Number n) {
      return n.doubleValue();
    }
    throw new IllegalArgumentException("analytic measure is not numeric: " + value);
  }

  private record IndexedPoint(int index, DataPoint point) {}
}
