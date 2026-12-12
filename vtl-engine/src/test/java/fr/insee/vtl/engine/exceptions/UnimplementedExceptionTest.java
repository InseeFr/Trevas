package fr.insee.vtl.engine.exceptions;

import static org.assertj.core.api.Assertions.assertThat;

import fr.insee.vtl.model.Positioned;
import fr.insee.vtl.model.exceptions.VtlScriptException;
import org.junit.jupiter.api.Test;

/**
 * Unit coverage for {@link UnimplementedException}. Analytic ops such as {@code first_value} are
 * implemented in-memory; this no longer asserts they throw.
 */
public class UnimplementedExceptionTest {

  @Test
  public void messageAndPosition() {
    Positioned.Position pos = new Positioned.Position("test", 1, 2, 3, 4);
    Positioned located = () -> pos;
    UnimplementedException ex = new UnimplementedException("pivot", located);
    assertThat(ex).isInstanceOf(VtlScriptException.class);
    assertThat(ex).hasMessageContaining("pivot");
    assertThat(ex.getPosition()).isEqualTo(pos);
  }
}
