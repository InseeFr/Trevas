package fr.insee.vtl.engine.semantics.hierarchy;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;
import static fr.insee.vtl.engine.utils.TypeChecking.assertTypeExpression;

import fr.insee.vtl.engine.VtlScriptEngine;
import fr.insee.vtl.engine.exceptions.InvalidArgumentException;
import fr.insee.vtl.engine.exceptions.UndefinedVariableException;
import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.engine.semantics.hierarchy.HierarchyRollup.InputSource;
import fr.insee.vtl.engine.semantics.hierarchy.HierarchyRollup.Mode;
import fr.insee.vtl.engine.semantics.hierarchy.HierarchyRollup.OutputMode;
import fr.insee.vtl.engine.visitors.expression.ExpressionVisitor;
import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.DatasetExpression;
import fr.insee.vtl.model.HierarchicalRuleset;
import fr.insee.vtl.model.Positioned;
import fr.insee.vtl.model.Structured;
import fr.insee.vtl.parser.VtlParser;
import java.util.Map;

/** Dispatch for the VTL {@code hierarchy} operator. */
public final class HierarchyExecutor {

  private HierarchyExecutor() {}

  public static DatasetExpression hierarchy(
      VtlParser.HierarchyOperatorsContext ctx,
      ExpressionVisitor expressionVisitor,
      VtlScriptEngine engine) {
    Positioned pos = fromContext(ctx);
    DatasetExpression dataset =
        (DatasetExpression)
            assertTypeExpression(expressionVisitor.visit(ctx.op), Dataset.class, ctx.op);

    HierarchicalRuleset ruleset =
        resolveRuleset(ctx.hrName.getText(), expressionVisitor, engine, pos);
    String ruleComponent = resolveRuleComponent(ctx, ruleset, dataset, pos);
    Mode mode = Mode.from(ctx.validationMode() != null ? ctx.validationMode().getText() : null);
    InputSource input =
        InputSource.from(
            ctx.inputModeHierarchy() != null ? ctx.inputModeHierarchy().getText() : null);
    OutputMode output =
        OutputMode.from(
            ctx.outputModeHierarchy() != null ? ctx.outputModeHierarchy().getText() : null);

    if (ctx.conditionClause() != null) {
      throw new VtlRuntimeException(
          new InvalidArgumentException("hierarchy condition clause is not supported yet", pos));
    }

    return new DatasetExpression(pos) {
      @Override
      public Dataset resolve(Map<String, Object> context) {
        return HierarchyRollup.apply(
            dataset.resolve(context), ruleset, ruleComponent, mode, input, output);
      }

      @Override
      public Structured.DataStructure getDataStructure() {
        return dataset.getDataStructure();
      }
    };
  }

  private static HierarchicalRuleset resolveRuleset(
      String name, ExpressionVisitor expressionVisitor, VtlScriptEngine engine, Positioned pos) {
    Object binding = expressionVisitor.lookupBinding(name);
    if (binding instanceof HierarchicalRuleset hr) {
      return hr;
    }
    Object fromEngine = engine.getContext().getAttribute(name);
    if (fromEngine instanceof HierarchicalRuleset hr) {
      return hr;
    }
    throw new VtlRuntimeException(new UndefinedVariableException(name, pos));
  }

  private static String resolveRuleComponent(
      VtlParser.HierarchyOperatorsContext ctx,
      HierarchicalRuleset ruleset,
      DatasetExpression dataset,
      Positioned pos) {
    if (ctx.ruleComponent != null) {
      String name = ctx.ruleComponent.getText();
      if (!dataset.getDataStructure().containsKey(name)) {
        throw new VtlRuntimeException(
            new InvalidArgumentException(
                "ComponentID " + name + " not contained in hierarchy operand", pos));
      }
      return name;
    }
    if (ruleset.isOnValueDomain()) {
      throw new VtlRuntimeException(
          new InvalidArgumentException(
              "hierarchy with a valuedomain ruleset requires rule <component>", pos));
    }
    String fromRuleset = ruleset.getVariable();
    if (dataset.getDataStructure().containsKey(fromRuleset)) {
      return fromRuleset;
    }
    throw new VtlRuntimeException(
        new InvalidArgumentException(
            "hierarchy requires rule <component> when the ruleset variable is not an identifier of the operand",
            pos));
  }
}
