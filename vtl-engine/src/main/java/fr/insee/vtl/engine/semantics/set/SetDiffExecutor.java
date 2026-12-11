package fr.insee.vtl.engine.semantics.set;

import fr.insee.vtl.model.DatasetExpression;
import fr.insee.vtl.model.ProcessingEngine;
import fr.insee.vtl.parser.VtlParser;
import java.util.List;

/** VTL {@code setdiff} orchestration. */
public final class SetDiffExecutor {

  private SetDiffExecutor() {}

  public static DatasetExpression setDiff(
      ProcessingEngine engine,
      DatasetExpression left,
      DatasetExpression right,
      VtlParser.SetOrSYmDiffAtomContext ctx) {
    SetStructureSupport.assertCompatible(List.of(left, right), List.of(ctx.left, ctx.right), ctx);
    return engine.executeSetDiff(left, right, SetStructureSupport.identifierNames(left));
  }
}
