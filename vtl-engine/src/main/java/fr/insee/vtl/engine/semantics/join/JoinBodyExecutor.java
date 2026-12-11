package fr.insee.vtl.engine.semantics.join;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;
import static fr.insee.vtl.engine.VtlScriptEngine.toPositioned;

import fr.insee.vtl.antlr.runtime.ParserRuleContext;
import fr.insee.vtl.engine.VtlScriptEngine;
import fr.insee.vtl.engine.exceptions.AlreadyDefinedException;
import fr.insee.vtl.engine.exceptions.InvalidArgumentException;
import fr.insee.vtl.engine.exceptions.UndefinedVariableException;
import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.engine.semantics.aggregation.VtlParseTrees;
import fr.insee.vtl.engine.semantics.clause.ClauseExecutor;
import fr.insee.vtl.engine.visitors.expression.ExpressionVisitor;
import fr.insee.vtl.model.DatasetExpression;
import fr.insee.vtl.model.ProcessingEngine;
import fr.insee.vtl.model.Structured.Component;
import fr.insee.vtl.parser.VtlParser;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Runs the VTL join body pipeline (filter → calc|apply|aggr → keep|drop → rename) on the virtual
 * joined dataset before alias stripping. Uses only {@link ProcessingEngine} primitives via {@link
 * ClauseExecutor} / {@link JoinApplyExecutor}.
 */
public final class JoinBodyExecutor {

  private JoinBodyExecutor() {}

  public static DatasetExpression applyIfPresent(
      DatasetExpression joined,
      VtlParser.JoinExprContext joinExpr,
      Map<String, DatasetExpression> operands,
      ProcessingEngine engine,
      VtlScriptEngine scriptEngine) {
    VtlParser.JoinBodyContext body = joinExpr.joinBody();
    if (body == null || !hasAnyClause(body)) {
      return joined;
    }
    return apply(joined, body, operands, engine, scriptEngine);
  }

  private static boolean hasAnyClause(VtlParser.JoinBodyContext body) {
    return body.filterClause() != null
        || body.calcClause() != null
        || body.joinApplyClause() != null
        || body.aggrClause() != null
        || body.keepOrDropClause() != null
        || body.renameClause() != null;
  }

  public static DatasetExpression apply(
      DatasetExpression joined,
      VtlParser.JoinBodyContext body,
      Map<String, DatasetExpression> operands,
      ProcessingEngine engine,
      VtlScriptEngine scriptEngine) {

    Set<String> aliases = Set.copyOf(operands.keySet());
    DatasetExpression current = joined;

    if (body.filterClause() != null) {
      ExpressionVisitor visitor =
          JoinScopedExpressionVisitor.create(current, aliases, engine, scriptEngine);
      current = ClauseExecutor.filter(current, body.filterClause(), visitor, engine);
    }

    int transformCount = 0;
    if (body.calcClause() != null) {
      transformCount++;
    }
    if (body.joinApplyClause() != null) {
      transformCount++;
    }
    if (body.aggrClause() != null) {
      transformCount++;
    }
    if (transformCount > 1) {
      throw new VtlRuntimeException(
          new InvalidArgumentException(
              "join body allows at most one of calc, apply, or aggr", fromContext(body)));
    }

    if (body.calcClause() != null) {
      ExpressionVisitor visitor =
          JoinScopedExpressionVisitor.create(current, aliases, engine, scriptEngine);
      current = ClauseExecutor.calc(current, body.calcClause(), visitor, engine);
    } else if (body.joinApplyClause() != null) {
      current =
          JoinApplyExecutor.apply(current, body.joinApplyClause(), operands, engine, scriptEngine);
    } else if (body.aggrClause() != null) {
      ExpressionVisitor visitor =
          JoinScopedExpressionVisitor.create(current, aliases, engine, scriptEngine);
      current = ClauseExecutor.aggr(current, body.aggrClause(), visitor, engine);
    }

    if (body.keepOrDropClause() != null) {
      current = keepOrDrop(current, body.keepOrDropClause(), aliases, engine);
    }
    if (body.renameClause() != null) {
      current = rename(current, body.renameClause(), aliases, engine);
    }
    return current;
  }

  private static DatasetExpression keepOrDrop(
      DatasetExpression dataset,
      VtlParser.KeepOrDropClauseContext ctx,
      Set<String> aliases,
      ProcessingEngine engine) {
    boolean keep = ctx.op.getType() == VtlParser.KEEP;
    var structure = dataset.getDataStructure();

    Map<String, ParserRuleContext> columns = new LinkedHashMap<>();
    for (VtlParser.ComponentIDContext componentId : ctx.componentID()) {
      String ref = VtlParseTrees.componentName(componentId);
      String physical = JoinBodyRefs.resolve(structure, ref, aliases, fromContext(componentId));
      columns.put(physical, componentId);
    }

    for (Map.Entry<String, ParserRuleContext> entry : columns.entrySet()) {
      Component component = structure.get(entry.getKey());
      if (component != null && component.isIdentifier()) {
        throw new VtlRuntimeException(
            new InvalidArgumentException(
                "cannot keep/drop identifiers", fromContext(entry.getValue())));
      }
    }

    List<String> outputColumns = new java.util.ArrayList<>();
    // Identifiers stay first, in virtual-DS order.
    for (Component identifier : structure.getIdentifiers()) {
      outputColumns.add(identifier.getName());
    }
    if (keep) {
      // Keep-list order for non-identifier components (VTL examples).
      for (String physical : columns.keySet()) {
        if (!outputColumns.contains(physical)) {
          outputColumns.add(physical);
        }
      }
    } else {
      for (String col : structure.keySet()) {
        if (!columns.containsKey(col) && !outputColumns.contains(col)) {
          outputColumns.add(col);
        }
      }
    }
    return engine.executeProject(dataset, outputColumns);
  }

  private static DatasetExpression rename(
      DatasetExpression dataset,
      VtlParser.RenameClauseContext ctx,
      Set<String> aliases,
      ProcessingEngine engine) {
    var structure = dataset.getDataStructure();
    Map<String, String> fromTo = new LinkedHashMap<>();
    Set<String> toSeen = new LinkedHashSet<>();
    Set<String> fromSeen = new LinkedHashSet<>();
    Map<String, ParserRuleContext> toCtxMap = new HashMap<>();

    for (VtlParser.RenameClauseItemContext renameCtx : ctx.renameClauseItem()) {
      String toName = VtlParseTrees.componentName(renameCtx.toName);
      String fromRef = VtlParseTrees.componentName(renameCtx.fromName);
      String fromName =
          JoinBodyRefs.resolve(structure, fromRef, aliases, fromContext(renameCtx.fromName));
      toCtxMap.put(toName, renameCtx.toName);

      if (!fromSeen.add(fromName)) {
        throw new VtlRuntimeException(
            new InvalidArgumentException(
                "duplicate from name '%s'".formatted(renameCtx.fromName.getText()),
                toPositioned(renameCtx.fromName)));
      }
      if (!structure.containsKey(fromName)) {
        throw new VtlRuntimeException(
            new UndefinedVariableException(toPositioned(renameCtx.fromName), dataset));
      }
      if (!toSeen.add(toName)) {
        throw new VtlRuntimeException(
            new AlreadyDefinedException(toPositioned(renameCtx.toName), dataset));
      }
      fromTo.put(fromName, toName);
    }

    final Set<String> untouched =
        structure.keySet().stream()
            .filter(c -> !fromTo.containsKey(c))
            .collect(Collectors.toCollection(LinkedHashSet::new));

    for (Map.Entry<String, String> e : fromTo.entrySet()) {
      if (untouched.contains(e.getValue())) {
        throw new VtlRuntimeException(
            new AlreadyDefinedException(toPositioned(toCtxMap.get(e.getValue())), dataset));
      }
    }

    return engine.executeRename(dataset, fromTo);
  }
}
