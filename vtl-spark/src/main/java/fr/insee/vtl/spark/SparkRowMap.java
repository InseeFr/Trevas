package fr.insee.vtl.spark;

import java.util.Collection;
import java.util.Map;
import java.util.Set;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;

/**
 * Row view as a map for {@link fr.insee.vtl.model.ResolvableExpression} evaluation. Converts Spark
 * cell values to VTL types using field {@code vtlType} metadata ({@code sql.Date}/{@code LocalDate}
 * -> {@code Instant}, SDMX/ISO strings -> {@code Interval}/{@code PeriodDuration}).
 */
class SparkRowMap implements Map<String, Object> {

  private final Row row;

  public SparkRowMap(Row row) {
    this.row = row;
  }

  @Override
  public int size() {
    throw new UnsupportedOperationException();
  }

  @Override
  public boolean isEmpty() {
    throw new UnsupportedOperationException();
  }

  @Override
  public boolean containsKey(Object key) {
    return row.fieldIndex((String) key) > -1;
  }

  @Override
  public boolean containsValue(Object value) {
    throw new UnsupportedOperationException();
  }

  @Override
  public Object get(Object key) {
    int index = row.fieldIndex((String) key);
    Object raw = row.get(index);
    StructField field = row.schema().fields()[index];
    Class<?> vtlType = vtlTypeOf(field);
    return SparkDataset.fromSparkValue(raw, vtlType);
  }

  private static Class<?> vtlTypeOf(StructField field) {
    Metadata metadata = field.metadata();
    if (metadata.contains("vtlType")) {
      try {
        return Class.forName(metadata.getString("vtlType"));
      } catch (ClassNotFoundException e) {
        // fall through
      }
    }
    return SparkDataset.toVtlType(field.dataType());
  }

  @Override
  public Object put(String key, Object value) {
    throw new UnsupportedOperationException();
  }

  @Override
  public Object remove(Object key) {
    throw new UnsupportedOperationException();
  }

  @Override
  public void putAll(Map<? extends String, ?> m) {
    throw new UnsupportedOperationException();
  }

  @Override
  public void clear() {
    throw new UnsupportedOperationException();
  }

  @Override
  public Set<String> keySet() {
    throw new UnsupportedOperationException();
  }

  @Override
  public Collection<Object> values() {
    throw new UnsupportedOperationException();
  }

  @Override
  public Set<Entry<String, Object>> entrySet() {
    throw new UnsupportedOperationException();
  }
}
