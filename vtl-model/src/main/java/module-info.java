/** This module contains the model describing VTL expressions and bindings. */
module fr.insee.vtl.model {
  requires java.scripting;
  requires transitive org.threeten.extra;

  exports fr.insee.vtl.model;
  exports fr.insee.vtl.model.exceptions;
  exports fr.insee.vtl.model.time;
}
