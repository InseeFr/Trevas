package fr.insee.vtl.engine.semantics.set;

import fr.insee.vtl.model.DatasetExpression;
import fr.insee.vtl.model.ProcessingEngine;
import fr.insee.vtl.parser.VtlParser;
import java.util.List;

/** VTL set-operator orchestration ({@code union}). */
public final class UnionExecutor {

  private UnionExecutor() {}

  public static DatasetExpression union(
      ProcessingEngine engine, List<DatasetExpression> datasets, VtlParser.UnionAtomContext ctx) {
    SetStructureSupport.assertCompatible(datasets, ctx.expr(), ctx);
    return engine.executeUnion(datasets, SetStructureSupport.identifierNames(datasets.get(0)));
  }
}
