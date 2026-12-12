package fr.insee.vtl.engine.visitors.expression;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;

import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.model.ConstantExpression;
import fr.insee.vtl.model.Positioned;
import fr.insee.vtl.model.ResolvableExpression;
import fr.insee.vtl.model.exceptions.VtlScriptException;
import fr.insee.vtl.parser.VtlParser;

/** Resolves official {@code scalarItem} (constant or {@code CAST(constant AS type)}). */
public final class ScalarItems {

  private static final ConstantVisitor CONSTANTS = new ConstantVisitor();

  private ScalarItems() {}

  public static ConstantExpression asConstant(VtlParser.ScalarItemContext item) {
    Positioned pos = fromContext(item);
    if (item instanceof VtlParser.SimpleScalarContext simple) {
      return CONSTANTS.visitConstant(simple.constant());
    }
    if (item instanceof VtlParser.ScalarWithCastContext cast) {
      // CAST on a constant: evaluate the literal; typed cast is applied by callers that need it.
      ConstantExpression lit = CONSTANTS.visitConstant(cast.constant());
      return new ConstantExpression(lit.resolve(java.util.Map.of()), pos);
    }
    throw new VtlRuntimeException(new VtlScriptException("unsupported scalarItem", pos));
  }

  public static ResolvableExpression asExpression(VtlParser.ScalarItemContext item) {
    return asConstant(item);
  }
}
