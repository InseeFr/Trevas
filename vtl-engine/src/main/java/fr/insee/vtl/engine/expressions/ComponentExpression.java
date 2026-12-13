package fr.insee.vtl.engine.expressions;

import fr.insee.vtl.model.Positioned;
import fr.insee.vtl.model.ResolvableExpression;
import fr.insee.vtl.model.Structured;
import java.util.Map;
import java.util.Objects;

/**
 * Resolvable expression that reads a dataset component value from the row context.
 *
 * <p>Lives in the engine module for historical reasons; prefer treating it as model-level API.
 */
public class ComponentExpression extends ResolvableExpression {

  private final Structured.Component component;

  public ComponentExpression(Structured.Component component, Positioned position) {
    super(position);
    this.component = Objects.requireNonNull(component);
  }

  public Structured.Component getComponent() {
    return component;
  }

  @Override
  public Object resolve(Map<String, Object> context) {
    return context.get(component.getName());
  }

  @Override
  public Class<?> getType() {
    return component.getType();
  }
}
