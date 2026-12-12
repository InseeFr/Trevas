package fr.insee.vtl.engine.visitors.expression;

import static fr.insee.vtl.engine.VtlScriptEngine.fromContext;

import fr.insee.vtl.antlr.runtime.Token;
import fr.insee.vtl.antlr.runtime.tree.TerminalNode;
import fr.insee.vtl.engine.exceptions.InvalidArgumentException;
import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.engine.expressions.CastExpression;
import fr.insee.vtl.model.ConstantExpression;
import fr.insee.vtl.model.Positioned;
import fr.insee.vtl.model.ResolvableExpression;
import fr.insee.vtl.model.exceptions.VtlScriptException;
import fr.insee.vtl.parser.VtlParser;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Map;
import org.threeten.extra.Interval;
import org.threeten.extra.PeriodDuration;

/** Resolves official {@code scalarItem} (constant or {@code CAST(constant, type[, mask])}). */
public final class ScalarItems {

  private static final ConstantVisitor CONSTANTS = new ConstantVisitor();

  private ScalarItems() {}

  public static ConstantExpression asConstant(VtlParser.ScalarItemContext item) {
    Positioned pos = fromContext(item);
    if (item instanceof VtlParser.SimpleScalarContext simple) {
      return CONSTANTS.visitConstant(simple.constant());
    }
    if (item instanceof VtlParser.ScalarWithCastContext cast) {
      return castConstant(cast, pos);
    }
    throw new VtlRuntimeException(new VtlScriptException("unsupported scalarItem", pos));
  }

  public static ResolvableExpression asExpression(VtlParser.ScalarItemContext item) {
    return asConstant(item);
  }

  private static ConstantExpression castConstant(
      VtlParser.ScalarWithCastContext cast, Positioned pos) {
    ConstantExpression lit = CONSTANTS.visitConstant(cast.constant());
    if (cast.basicScalarType() == null) {
      throw new VtlRuntimeException(
          new InvalidArgumentException("cast requires a basic scalar type target", pos));
    }
    Token symbol = ((TerminalNode) cast.basicScalarType().getChild(0)).getSymbol();
    Class<?> outputClass = outputClass(symbol.getType(), symbol.getText(), pos);
    TerminalNode maskNode = cast.STRING_CONSTANT();
    String mask =
        maskNode == null
            ? null
            : maskNode.getText().replace("\"", "").replace("YYYY", "yyyy").replace("DD", "dd");
    try {
      ResolvableExpression typed = new CastExpression(pos, lit, mask, outputClass);
      return new ConstantExpression(typed.resolve(Map.of()), pos);
    } catch (VtlScriptException e) {
      throw new VtlRuntimeException(e);
    }
  }

  private static Class<?> outputClass(int basicScalarType, String basicScalarText, Positioned pos) {
    return switch (basicScalarType) {
      case VtlParser.STRING -> String.class;
      case VtlParser.INTEGER -> Long.class;
      case VtlParser.NUMBER -> Double.class;
      case VtlParser.BOOLEAN -> Boolean.class;
      case VtlParser.DATE -> Instant.class;
      case VtlParser.DURATION -> PeriodDuration.class;
      case VtlParser.TIME_PERIOD -> Interval.class;
      case VtlParser.TIME -> OffsetDateTime.class;
      default ->
          throw new VtlRuntimeException(
              new InvalidArgumentException(
                  "basic scalar type " + basicScalarText + " unsupported", pos));
    };
  }
}
