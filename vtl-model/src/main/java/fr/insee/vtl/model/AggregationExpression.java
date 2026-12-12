package fr.insee.vtl.model;

import java.time.Instant;
import java.util.*;
import java.util.function.BiConsumer;
import java.util.function.BinaryOperator;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collector;
import java.util.stream.Collectors;

/**
 * The <code>AggregationExpression</code> class is an abstract representation of an aggregation
 * expression.
 */
public class AggregationExpression
    implements Collector<Structured.DataPoint, Object, Object>, TypedExpression {

  private final Collector<Structured.DataPoint, ?, ?> aggregation;
  private final Class<?> type;

  /** Optional input column for PE pushdown (e.g. Spark); null means use the output alias. */
  private String sourceColumn;

  /**
   * Constructor taking a collector of data points and an intended type for the aggregation results.
   *
   * @param aggregation Collector of data points.
   * @param type Expected type for aggregation results.
   */
  protected AggregationExpression(
      Collector<Structured.DataPoint, ?, ?> aggregation, Class<?> type) {
    this.aggregation = aggregation;
    this.type = type;
  }

  /**
   * Column to aggregate when the PE cannot evaluate the embedded collector (simple measure names).
   * Empty for {@link #count()} or when the map key already is the source column.
   */
  public Optional<String> sourceColumn() {
    return Optional.ofNullable(sourceColumn);
  }

  /**
   * Sets the PE source-column hint and returns {@code this} (aggregations are not shared across
   * plans).
   */
  public AggregationExpression withSourceColumn(String sourceColumn) {
    this.sourceColumn = Objects.requireNonNull(sourceColumn, "sourceColumn");
    return this;
  }

  /**
   * Constructor based on an input expression, a data point collector and an expected type. The
   * input expression is applied to each data point before it is accepted by the data point
   * collector.
   *
   * @param expression The input resolvable expression.
   * @param collector The data point collector.
   * @param type The expected type of the aggregation expression results.
   */
  public <T> AggregationExpression(
      ResolvableExpression expression, Collector<Object, ?, T> collector, Class<T> type) {
    this(Collectors.mapping(expression::resolve, collector), type);
  }

  /**
   * Returns an aggregation expression that counts data points and returns a long integer.
   *
   * @return The counting expression.
   */
  public static AggregationExpression count() {
    return new CountAggregationExpression(Collectors.counting(), Long.class);
  }

  public static class CountAggregationExpression extends AggregationExpression {
    private CountAggregationExpression(
        Collector<Structured.DataPoint, ?, ?> aggregation, Class<?> type) {
      super(aggregation, type);
    }
  }

  /**
   * Returns an aggregation expression that averages an expression on data points and returns a
   * double number.
   *
   * @param expression The expression on data points.
   * @return The averaging expression.
   */
  public static AggregationExpression avg(ResolvableExpression expression) {
    if (Long.class.equals(expression.getType())) {
      return new AverageAggregationExpression(
          expression, Collectors.averagingLong(value -> (Long) value), Double.class);
    } else if (Double.class.equals(expression.getType())) {
      return new AverageAggregationExpression(
          expression, Collectors.averagingDouble(value -> (Double) value), Double.class);
    } else {
      // Type asserted in visitor.
      throw new Error("unexpected type");
    }
  }

  public static class AverageAggregationExpression extends AggregationExpression {
    public <T> AverageAggregationExpression(
        ResolvableExpression expression, Collector<Object, ?, T> collector, Class<T> type) {
      super(expression, collector, type);
    }
  }

  /**
   * Returns an aggregation expression that sums an expression on data points.
   *
   * <p>Result type matches the operand: {@link Long} (VTL INTEGER) stays {@link Long}; {@link
   * Double} (VTL NUMBER) stays {@link Double}. See VTL 2.2 integer preservation for {@code sum} /
   * {@code min} / {@code max} (sdmx-twg/vtl#708).
   *
   * @param expression The expression on data points.
   * @return The summing expression.
   */
  public static AggregationExpression sum(ResolvableExpression expression) {
    Class<?> operandType = expression.getType();
    if (Double.class.equals(operandType)) {
      return new SumAggregationExpression(
          expression, Collectors.summingDouble(value -> (Double) value), Double.class);
    }
    if (Long.class.equals(operandType)) {
      return new SumAggregationExpression(
          expression, Collectors.summingLong(value -> (Long) value), Long.class);
    }
    // Type asserted in visitor.
    throw new Error("unexpected type");
  }

  public static class SumAggregationExpression extends AggregationExpression {
    public <T> SumAggregationExpression(
        ResolvableExpression expression, Collector<Object, ?, T> collector, Class<T> type) {
      super(expression, collector, type);
    }
  }

  /**
   * Returns an aggregation expression that give median of an expression on data points and returns
   * a double number.
   *
   * @param expression The expression on data points.
   * @return The median expression.
   */
  public static AggregationExpression median(ResolvableExpression expression) {
    if (Long.class.equals(expression.getType())) {
      return new MedianAggregationExpression(
          expression, Collectors.mapping(v -> (Long) v, medianCollectorLong()), Double.class);
    } else if (Double.class.equals(expression.getType())) {
      return new MedianAggregationExpression(
          expression, Collectors.mapping(v -> (Double) v, medianCollectorDouble()), Double.class);
    } else {
      // Type asserted in visitor.
      throw new Error("unexpected type");
    }
  }

  public static class MedianAggregationExpression extends AggregationExpression {
    public <T> MedianAggregationExpression(
        ResolvableExpression expression, Collector<Object, ?, T> collector, Class<T> type) {
      super(expression, collector, type);
    }
  }

  /**
   * Returns an aggregation expression that give max of an expression on data points and returns a
   * long integer or double number.
   *
   * @param expression The expression on data points.
   * @return The max expression.
   */
  public static AggregationExpression max(ResolvableExpression expression) {
    Class<?> type = expression.getType();

    if (Long.class.equals(type)) {
      return maxAggregation(expression, Long.class);
    } else if (Double.class.equals(type)) {
      return maxAggregation(expression, Double.class);
    } else if (String.class.equals(type)) {
      return maxAggregation(expression, String.class);
    } else if (Boolean.class.equals(type)) {
      return maxAggregation(expression, Boolean.class);
    } else if (Instant.class.equals(type)) {
      return maxAggregation(expression, Instant.class);
    } else {
      throw new Error("unexpected type");
    }
  }

  private static <T extends Comparable<? super T>> AggregationExpression maxAggregation(
      ResolvableExpression expression, Class<T> type) {
    Comparator<T> comparator = Comparator.nullsFirst(Comparator.naturalOrder());
    Collector<Object, ?, T> collector =
        Collectors.collectingAndThen(
            Collectors.mapping(type::cast, Collectors.maxBy(comparator)), opt -> opt.orElse(null));
    return new MaxAggregationExpression(expression, collector, type);
  }

  public static class MaxAggregationExpression extends AggregationExpression {
    public <T> MaxAggregationExpression(
        ResolvableExpression expression, Collector<Object, ?, T> collector, Class<T> type) {
      super(expression, collector, type);
    }
  }

  /**
   * Returns an aggregation expression that give min of an expression on data points and returns a
   * long integer or double number.
   *
   * @param expression The expression on data points.
   * @return The min expression.
   */
  public static AggregationExpression min(ResolvableExpression expression) {
    Class<?> type = expression.getType();

    if (Long.class.equals(type)) {
      return minAggregation(expression, Long.class);
    } else if (Double.class.equals(type)) {
      return minAggregation(expression, Double.class);
    } else if (String.class.equals(type)) {
      return minAggregation(expression, String.class);
    } else if (Boolean.class.equals(type)) {
      return minAggregation(expression, Boolean.class);
    } else if (Instant.class.equals(type)) {
      return minAggregation(expression, Instant.class);
    } else {
      throw new Error("unexpected type");
    }
  }

  private static <T extends Comparable<? super T>> AggregationExpression minAggregation(
      ResolvableExpression expression, Class<T> type) {
    Comparator<T> comparator = Comparator.nullsFirst(Comparator.naturalOrder());
    Collector<Object, ?, T> collector =
        Collectors.collectingAndThen(
            Collectors.mapping(type::cast, Collectors.minBy(comparator)), opt -> opt.orElse(null));
    return new MinAggregationExpression(expression, collector, type);
  }

  public static class MinAggregationExpression extends AggregationExpression {
    public <T> MinAggregationExpression(
        ResolvableExpression expression, Collector<Object, ?, T> collector, Class<T> type) {
      super(expression, collector, type);
    }
  }

  /**
   * Min with nulls-first semantics for viral attribute aggregation (NULL prevails over values).
   *
   * <p>Distinct from measure {@link #min} so Spark can emit SQL that does not skip nulls.
   */
  public static AggregationExpression viralMin(ResolvableExpression expression) {
    Class<?> type = expression.getType();
    if (Long.class.equals(type)) {
      return viralMinAggregation(expression, Long.class);
    }
    if (Double.class.equals(type)) {
      return viralMinAggregation(expression, Double.class);
    }
    if (String.class.equals(type)) {
      return viralMinAggregation(expression, String.class);
    }
    if (Boolean.class.equals(type)) {
      return viralMinAggregation(expression, Boolean.class);
    }
    if (Instant.class.equals(type)) {
      return viralMinAggregation(expression, Instant.class);
    }
    throw new Error("unexpected type");
  }

  private static <T extends Comparable<? super T>> AggregationExpression viralMinAggregation(
      ResolvableExpression expression, Class<T> type) {
    Comparator<T> comparator = Comparator.nullsFirst(Comparator.naturalOrder());
    Collector<Object, ?, T> collector =
        Collectors.collectingAndThen(
            Collectors.mapping(type::cast, Collectors.minBy(comparator)), opt -> opt.orElse(null));
    return new ViralMinAggregationExpression(expression, collector, type);
  }

  public static class ViralMinAggregationExpression extends MinAggregationExpression {
    public <T> ViralMinAggregationExpression(
        ResolvableExpression expression, Collector<Object, ?, T> collector, Class<T> type) {
      super(expression, collector, type);
    }
  }

  /**
   * Returns an aggregation expression that give population standard deviation of an expression on
   * data points and returns a double number.
   *
   * @param expression The expression on data points.
   * @return The population standard deviation expression.
   */
  public static AggregationExpression stdDevPop(ResolvableExpression expression) {
    if (Long.class.equals(expression.getType())) {
      return new StdDevPopAggregationExpression(
          expression, Collectors.mapping(v -> (Long) v, stdDevPopCollectorLong()), Double.class);
    } else if (Double.class.equals(expression.getType())) {
      return new StdDevPopAggregationExpression(
          expression,
          Collectors.mapping(v -> (Double) v, stdDevPopCollectorDouble()),
          Double.class);
    } else {
      // Type asserted in visitor.
      throw new Error("unexpected type");
    }
  }

  public static class StdDevPopAggregationExpression extends AggregationExpression {
    public <T> StdDevPopAggregationExpression(
        ResolvableExpression expression, Collector<Object, ?, T> collector, Class<T> type) {
      super(expression, collector, type);
    }
  }

  /**
   * Returns an aggregation expression that give sample standard deviation of an expression on data
   * points and returns a double number.
   *
   * @param expression The expression on data points.
   * @return The sample standard deviation expression.
   */
  public static AggregationExpression stdDevSamp(ResolvableExpression expression) {
    if (Long.class.equals(expression.getType())) {
      return new StdDevSampAggregationExpression(
          expression, Collectors.mapping(v -> (Long) v, stdDevSampCollectorLong()), Double.class);
    } else if (Double.class.equals(expression.getType())) {
      return new StdDevSampAggregationExpression(
          expression,
          Collectors.mapping(v -> (Double) v, stdDevSampCollectorDouble()),
          Double.class);
    } else {
      // Type asserted in visitor.
      throw new Error("unexpected type");
    }
  }

  public static class StdDevSampAggregationExpression extends AggregationExpression {
    public <T> StdDevSampAggregationExpression(
        ResolvableExpression expression, Collector<Object, ?, T> collector, Class<T> type) {
      super(expression, collector, type);
    }
  }

  /**
   * Returns an aggregation expression that give population variance of an expression on data points
   * and returns a double number.
   *
   * @param expression The expression on data points.
   * @return The population variance expression.
   */
  public static AggregationExpression varPop(ResolvableExpression expression) {
    if (Long.class.equals(expression.getType())) {
      return new VarPopAggregationExpression(
          expression, Collectors.mapping(v -> (Long) v, varPopCollectorLong()), Double.class);
    } else if (Double.class.equals(expression.getType())) {
      return new VarPopAggregationExpression(
          expression, Collectors.mapping(v -> (Double) v, varPopCollectorDouble()), Double.class);
    } else {
      // Type asserted in visitor.
      throw new Error("unexpected type");
    }
  }

  public static class VarPopAggregationExpression extends AggregationExpression {
    public <T> VarPopAggregationExpression(
        ResolvableExpression expression, Collector<Object, ?, T> collector, Class<T> type) {
      super(expression, collector, type);
    }
  }

  /**
   * Returns an aggregation expression that give sample variance of an expression on data points and
   * returns a double number.
   *
   * @param expression The expression on data points.
   * @return The sample variance expression.
   */
  public static AggregationExpression varSamp(ResolvableExpression expression) {
    if (Long.class.equals(expression.getType())) {
      return new VarSampAggregationExpression(
          expression, Collectors.mapping(v -> (Long) v, varSampCollectorLong()), Double.class);
    } else if (Double.class.equals(expression.getType())) {
      return new VarSampAggregationExpression(
          expression, Collectors.mapping(v -> (Double) v, varSampCollectorDouble()), Double.class);
    } else {
      // Type asserted in visitor.
      throw new Error("unexpected type");
    }
  }

  public static class VarSampAggregationExpression extends AggregationExpression {
    public <T> VarSampAggregationExpression(
        ResolvableExpression expression, Collector<Object, ?, T> collector, Class<T> type) {
      super(expression, collector, type);
    }
  }

  private static Collector<Long, List<Long>, Double> medianCollectorLong() {
    return Collector.of(
        ArrayList::new,
        List::add,
        (longs, longs2) -> {
          longs.addAll(longs2);
          return longs;
        },
        longs -> {
          if (longs.contains(null)) return null;
          Collections.sort(longs);
          if (longs.size() % 2 == 0) {
            return (double) (longs.get(longs.size() / 2 - 1) + longs.get(longs.size() / 2)) / 2;
          } else {
            return (double) longs.get(longs.size() / 2);
          }
        });
  }

  private static Collector<Double, List<Double>, Double> medianCollectorDouble() {
    return Collector.of(
        ArrayList::new,
        List::add,
        (longs, longs2) -> {
          longs.addAll(longs2);
          return longs;
        },
        longs -> {
          if (longs.contains(null)) return null;
          Collections.sort(longs);
          if (longs.size() % 2 == 0) {
            return (longs.get(longs.size() / 2 - 1) + longs.get(longs.size() / 2)) / 2;
          } else {
            return longs.get(longs.size() / 2);
          }
        });
  }

  private static Collector<Long, ?, Double> stdDevPopCollectorLong() {
    return WelfordAccumulator.longStdDevCollector(true);
  }

  private static Collector<Double, ?, Double> stdDevPopCollectorDouble() {
    return WelfordAccumulator.doubleStdDevCollector(true);
  }

  private static Collector<Long, ?, Double> stdDevSampCollectorLong() {
    return WelfordAccumulator.longStdDevCollector(false);
  }

  private static Collector<Double, ?, Double> stdDevSampCollectorDouble() {
    return WelfordAccumulator.doubleStdDevCollector(false);
  }

  private static Collector<Long, ?, Double> varPopCollectorLong() {
    return WelfordAccumulator.longVarianceCollector(true);
  }

  private static Collector<Double, ?, Double> varPopCollectorDouble() {
    return WelfordAccumulator.doubleVarianceCollector(true);
  }

  private static Collector<Long, ?, Double> varSampCollectorLong() {
    return WelfordAccumulator.longVarianceCollector(false);
  }

  private static Collector<Double, ?, Double> varSampCollectorDouble() {
    return WelfordAccumulator.doubleVarianceCollector(false);
  }

  @Override
  public Class<?> getType() {
    return type;
  }

  @Override
  public Supplier<Object> supplier() {
    return (Supplier<Object>) aggregation.supplier();
  }

  @Override
  public BiConsumer<Object, Structured.DataPoint> accumulator() {
    return (BiConsumer<Object, Structured.DataPoint>) aggregation.accumulator();
  }

  @Override
  public BinaryOperator<Object> combiner() {
    return (BinaryOperator<Object>) aggregation.combiner();
  }

  @Override
  public Function<Object, Object> finisher() {
    return (Function<Object, Object>) aggregation.finisher();
  }

  @Override
  public Set<Characteristics> characteristics() {
    return aggregation.characteristics();
  }

  @Override
  public boolean equals(Object obj) {
    if (this == obj) {
      return true;
    }
    if (!(obj instanceof AggregationExpression other)) {
      return false;
    }
    return getClass().equals(other.getClass())
        && Objects.equals(type, other.type)
        && aggregation.getClass().equals(other.aggregation.getClass())
        && Objects.equals(characteristics(), other.characteristics());
  }

  @Override
  public int hashCode() {
    return Objects.hash(getClass(), type, aggregation.getClass(), characteristics());
  }
}
