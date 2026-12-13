package fr.insee.vtl.engine.semantics.time;

import fr.insee.vtl.model.Positioned;
import fr.insee.vtl.model.ResolvableExpression;
import java.util.Map;
import org.threeten.extra.Interval;

/**
 * Unbound {@code time_agg("A")} placeholder used in {@code group all}; {@link
 * fr.insee.vtl.engine.semantics.aggregation.GroupingResolver} binds it to the time identifier.
 */
public final class TimeAggExpression extends ResolvableExpression {

  private final String periodIndTo;

  public TimeAggExpression(String periodIndTo, Positioned position) {
    super(position);
    this.periodIndTo = periodIndTo;
  }

  public String periodIndTo() {
    return periodIndTo;
  }

  @Override
  public Object resolve(Map<String, Object> context) {
    throw new IllegalStateException("unbound time_agg must be bound to a time identifier first");
  }

  @Override
  public Class<?> getType() {
    return Interval.class;
  }
}
