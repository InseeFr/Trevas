package fr.insee.vtl.engine.semantics.set;

import fr.insee.vtl.model.DatasetExpression;
import fr.insee.vtl.model.ProcessingEngine;
import fr.insee.vtl.parser.VtlParser;
import java.util.List;

/** VTL {@code intersect} orchestration. */
public final class IntersectExecutor {

  private IntersectExecutor() {}

  public static DatasetExpression intersect(
      ProcessingEngine engine,
      List<DatasetExpression> datasets,
      VtlParser.IntersectAtomContext ctx) {
    SetStructureSupport.assertCompatible(datasets, ctx.expr(), ctx);
    return engine.executeIntersect(datasets, SetStructureSupport.identifierNames(datasets.get(0)));
  }
}
