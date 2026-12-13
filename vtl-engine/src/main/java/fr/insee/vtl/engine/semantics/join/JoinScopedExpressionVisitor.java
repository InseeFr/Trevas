package fr.insee.vtl.engine.semantics.join;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;

import fr.insee.vtl.engine.VtlScriptEngine;
import fr.insee.vtl.engine.expressions.ComponentExpression;
import fr.insee.vtl.engine.visitors.expression.ExpressionVisitor;
import fr.insee.vtl.model.DatasetExpression;
import fr.insee.vtl.model.ProcessingEngine;
import fr.insee.vtl.model.ResolvableExpression;
import fr.insee.vtl.model.Structured.Component;
import fr.insee.vtl.model.Structured.DataStructure;
import fr.insee.vtl.parser.VtlParser;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Expression visitor for join-body clauses: physical columns are bound as components, and {@code
 * alias#component} membership resolves to the physical join column (row-wise {@link
 * ComponentExpression}), not a dataset membership projection.
 */
public final class JoinScopedExpressionVisitor extends ExpressionVisitor {

  private final DataStructure structure;
  private final Set<String> aliases;

  private JoinScopedExpressionVisitor(
      Map<String, Object> context,
      ProcessingEngine processingEngine,
      VtlScriptEngine engine,
      DataStructure structure,
      Set<String> aliases) {
    super(context, processingEngine, engine);
    this.structure = structure;
    this.aliases = aliases;
  }

  public static JoinScopedExpressionVisitor create(
      DatasetExpression dataset,
      Set<String> aliases,
      ProcessingEngine processingEngine,
      VtlScriptEngine engine) {
    DataStructure structure = dataset.getDataStructure();
    Map<String, Object> componentMap = new HashMap<>();
    structure.values().forEach(component -> componentMap.put(component.getName(), component));
    return new JoinScopedExpressionVisitor(
        componentMap, processingEngine, engine, structure, aliases);
  }

  @Override
  public ResolvableExpression visitMembershipExpr(VtlParser.MembershipExprContext ctx) {
    if (ctx.expr() instanceof VtlParser.VarIdExprContext varIdCtx) {
      String alias = varIdCtx.getText();
      if (aliases.contains(alias)) {
        String member = ctx.simpleComponentId().getText();
        String physical =
            JoinBodyRefs.resolve(structure, alias + "#" + member, aliases, fromContext(ctx));
        Component component = structure.get(physical);
        return new ComponentExpression(component, fromContext(ctx));
      }
    }
    return super.visitMembershipExpr(ctx);
  }
}
