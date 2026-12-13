package fr.insee.vtl.engine.visitors;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;

import fr.insee.vtl.engine.exceptions.InvalidArgumentException;
import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.model.Structured;
import fr.insee.vtl.parser.VtlBaseVisitor;
import fr.insee.vtl.parser.VtlParser;
import java.util.ArrayList;
import java.util.List;

/**
 * Resolves {@code group by} / {@code group except} into the identifier names used for aggregation.
 *
 * <p>{@code group except} keeps all identifiers that are <em>not</em> listed (VTL Reference Manual
 * - Aggregate invocation / Aggregation clause).
 */
public class GroupByVisitor extends VtlBaseVisitor<List<String>> {

  private final Structured.DataStructure dataStructure;

  public GroupByVisitor(Structured.DataStructure dataStructure) {
    this.dataStructure = dataStructure;
  }

  private String getName(VtlParser.ComponentIDContext ctx) {
    String text = ctx.getText();
    if (text.startsWith("'") && text.endsWith("'")) {
      text = text.substring(1, text.length() - 1);
    }
    return text;
  }

  @Override
  protected List<String> defaultResult() {
    return List.of();
  }

  @Override
  public List<String> visitGroupByOrExcept(VtlParser.GroupByOrExceptContext ctx) {
    List<String> componentNames = new ArrayList<>(ctx.componentID().size());
    boolean except = ctx.EXCEPT() != null;
    for (var component : ctx.componentID()) {
      var componentName = getName(component);
      if (!dataStructure.containsKey(componentName)) {
        throw new VtlRuntimeException(
            new InvalidArgumentException(
                "unknown component %s".formatted(componentName), fromContext(component)));
      }
      // group except lists Identifiers to drop. group by may list attributes/measures that
      // become Identifiers of the result (AggregationResultStructureBuilder).
      if (except && !dataStructure.get(componentName).isIdentifier()) {
        throw new VtlRuntimeException(
            new InvalidArgumentException(
                "grouping component %s is not an identifier".formatted(componentName),
                fromContext(component)));
      }
      componentNames.add(componentName);
    }
    if (ctx.BY() != null) {
      return List.copyOf(componentNames);
    }
    if (except) {
      return dataStructure.getIdentifiers().stream()
          .map(Structured.Component::getName)
          .filter(name -> !componentNames.contains(name))
          .toList();
    }
    throw new UnsupportedOperationException();
  }
}
