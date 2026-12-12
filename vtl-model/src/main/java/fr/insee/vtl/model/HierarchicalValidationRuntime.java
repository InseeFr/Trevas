package fr.insee.vtl.model;

import java.util.Map;

/**
 * Optional PE capability for {@code check_hierarchy}: column bindings and equality filters without
 * VTL/SQL text. Implemented by Spark; not required of the in-memory PE.
 */
public interface HierarchicalValidationRuntime {

  Map<String, Object> columnBindings(
      DatasetExpression dataset, String keyColumn, String valueColumn);

  /**
   * Rows where {@code column} equals {@code equalValue}. If the filter is empty, keeps one row so
   * schema/calc can still run for absent value-domain codes.
   */
  DatasetExpression filterEqualKeepingSchema(
      DatasetExpression dataset, String column, String equalValue);
}
