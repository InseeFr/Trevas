package fr.insee.vtl.prov.utils;

import java.util.UUID;

/** Small helpers for provenance identifiers. */
public class ProvenanceUtils {

  public static String generateUUID() {
    return UUID.randomUUID().toString();
  }
}
