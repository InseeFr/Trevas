package fr.insee.vtl.engine.exceptions;

import fr.insee.vtl.model.Positioned;
import fr.insee.vtl.model.exceptions.VtlScriptException;

/** Thrown when a VTL function or operator name cannot be resolved. */
public class FunctionNotFoundException extends VtlScriptException {

  public FunctionNotFoundException(String funcName, Positioned element) {
    super("function '%s' not found".formatted(funcName), element);
  }
}
