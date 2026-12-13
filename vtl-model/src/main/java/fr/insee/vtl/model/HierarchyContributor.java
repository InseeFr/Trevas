package fr.insee.vtl.model;

/**
 * One right-hand side code item of a hierarchical equality rule, with its sign ({@code +1} or
 * {@code -1}).
 */
public record HierarchyContributor(String code, int sign) {

  public HierarchyContributor {
    if (code == null || code.isBlank()) {
      throw new IllegalArgumentException("hierarchy contributor code is blank");
    }
    if (sign != 1 && sign != -1) {
      throw new IllegalArgumentException("hierarchy contributor sign must be +1 or -1");
    }
  }
}
