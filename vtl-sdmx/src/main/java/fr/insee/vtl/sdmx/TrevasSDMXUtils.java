package fr.insee.vtl.sdmx;

import static fr.insee.vtl.model.Structured.Component;

import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.Structured;
import io.sdmx.api.io.IReadableDataLocation;
import io.sdmx.api.sdmx.constants.TEXT_TYPE;
import io.sdmx.api.sdmx.model.beans.ISdmxBeans;
import io.sdmx.api.sdmx.model.beans.base.IComponentBean;
import io.sdmx.api.sdmx.model.beans.base.INamedBean;
import io.sdmx.api.sdmx.model.beans.datastructure.IDataStructureBean;
import io.sdmx.api.sdmx.model.beans.datastructure.IDataflowBean;
import io.sdmx.api.sdmx.model.beans.reference.ICrossReferenceBean;
import io.sdmx.api.sdmx.model.beans.transformation.IVtlMappingBean;
import io.sdmx.format.ml.api.engine.IStaxStructureReaderEngine;
import io.sdmx.format.ml.engine.structure.reader.v3.StaxStructureReaderEngineV3_0;
import io.sdmx.im.beans.builder.V3BeansBuilder;
import io.sdmx.utils.core.io.InMemoryReadableDataLocation;
import io.sdmx.utils.core.io.ReadableDataLocationTmp;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.stream.Collector;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Helpers to parse SDMX-ML 3.0 structures and map them to Trevas {@link
 * fr.insee.vtl.model.Structured.DataStructure}.
 */
public class TrevasSDMXUtils {

  /** Fixture / registry payloads use SDMX-ML 3.0 ({@code schemas/v3_0}). */
  private static final IStaxStructureReaderEngine structureReaderSDMX3 =
      StaxStructureReaderEngineV3_0.getInstance();

  public static ISdmxBeans parseSdmxBeans(IReadableDataLocation rdl) {
    return structureReaderSDMX3.getSdmxBeans(rdl, V3BeansBuilder.DEFAULT_INSTANCE);
  }

  public static Map<String, Structured.DataStructure> parseDataStructure(ISdmxBeans sdmxBeans) {
    Map<String, IDataStructureBean> mapping = vtlMapping(sdmxBeans);
    Map<String, IDataStructureBean> dataflows = dataflows(sdmxBeans);
    return Stream.concat(
            dataflows.entrySet().stream().filter(e -> !mapping.containsValue(e.getValue())),
            mapping.entrySet().stream())
        .collect(Collectors.toMap(Map.Entry::getKey, e -> convertStructure(e.getValue())));
  }

  public static Map<String, Structured.DataStructure> parseMappedDataStructure(
      ISdmxBeans sdmxBeans) {
    Map<String, IDataStructureBean> mapping = vtlMapping(sdmxBeans);
    return mapping.entrySet().stream()
        .collect(Collectors.toMap(Map.Entry::getKey, e -> convertStructure(e.getValue())));
  }

  private static Structured.DataStructure convertStructure(IDataStructureBean sdmxStructure) {
    List<Component> components =
        sdmxStructure.getComponents().stream()
            .map(
                sdmxComp -> {
                  Dataset.Role role = convertTypeToRole(sdmxComp.getType());
                  String name = sdmxComp.getId();
                  Class<?> type = convertType(sdmxComp);
                  boolean nullable = true;
                  String valuedomain = convertValuedomain(sdmxComp);
                  return new Component(name, type, role, nullable, valuedomain);
                })
            .collect(Collectors.toList());
    return new Structured.DataStructure(components);
  }

  private static Class<?> convertType(IComponentBean sdmxComp) {
    TEXT_TYPE textType = sdmxComp.getTextType();
    if (textType == null) {
      textType = TEXT_TYPE.STRING;
    }
    return switch (textType) {
      case INTEGER, LONG, BIG_INTEGER -> Long.class;
      case FLOAT, DOUBLE, DECIMAL, NUMERIC -> Double.class;
      case BOOLEAN -> Boolean.class;
      // TODO: add the right Duration class (PeriodDuration)
      // case OBSERVATIONAL_TIME_PERIOD:
      // case REPORTING_TIME_PERIOD:
      //    return PeriodDuration.class;
      default -> String.class;
    };
  }

  private static String convertValuedomain(IComponentBean sdmxComp) {
    if (null == sdmxComp.getRepresentation()
        || null == sdmxComp.getRepresentation().getRepresentation()) return null;
    var codelistRef = sdmxComp.getRepresentation().getRepresentation();
    if (codelistRef == null || codelistRef.getReference() == null) {
      return null;
    }
    return codelistRef.getReference().getIdentifiableId();
  }

  private static Dataset.Role convertTypeToRole(IComponentBean.COMPONENT_TYPE type) {
    return switch (type) {
      case MEASURE -> Dataset.Role.MEASURE;
      case ATTRIBUTE, METADATA_ATTRIBUE -> Dataset.Role.ATTRIBUTE;
      case DIMENSION -> Dataset.Role.IDENTIFIER;
      default -> throw new UnsupportedOperationException("unsupported role " + type);
    };
  }

  public static Structured.DataStructure buildStructureFromSDMX3(
      ISdmxBeans beans, String structureID) {
    var structures = parseDataStructure(beans);
    return structures.get(structureID);
  }

  public static <T> Collector<T, ?, T> toSingleton() {
    return Collectors.collectingAndThen(
        Collectors.toList(),
        list -> {
          if (list.size() != 1) {
            throw new IllegalStateException();
          }
          return list.get(0);
        });
  }

  private static IDataStructureBean resolveDataStructure(
      ISdmxBeans sdmxBeans, ICrossReferenceBean<IDataStructureBean> dataStructureRef) {
    return sdmxBeans.getDataStructures().stream()
        .filter(dataStructureRef::isMatch)
        .collect(toSingleton());
  }

  public static Map<String, IDataStructureBean> dataflows(ISdmxBeans sdmxBeans) {
    return sdmxBeans.getDataflows().stream()
        .map(IDataflowBean::getDataStructureRef)
        .map(ref -> resolveDataStructure(sdmxBeans, ref))
        .collect(Collectors.toMap(INamedBean::getId, dataStructureBean -> dataStructureBean));
  }

  public static Map<String, IDataStructureBean> vtlMapping(ISdmxBeans sdmxBeans) {
    // Find the structure using the mapping.
    // mapping -> dataflow -> structure.
    return sdmxBeans.getVtlMappingSchemeBean().stream()
        .flatMap(m -> m.getItems().stream())
        .map(IVtlMappingBean.class::cast)
        .collect(
            Collectors.toMap(
                IVtlMappingBean::getAlias,
                m ->
                    sdmxBeans.getDataflows().stream()
                        .filter(df -> m.getMapped().isMatch(df))
                        .map(IDataflowBean::getDataStructureRef)
                        .map(ref -> resolveDataStructure(sdmxBeans, ref))
                        .collect(toSingleton())));
  }

  public static Structured.DataStructure buildStructureFromSDMX3(
      IReadableDataLocation rdl, String structureID) {
    ISdmxBeans sdmxBeans = parseSdmxBeans(rdl);
    return buildStructureFromSDMX3(sdmxBeans, structureID);
  }

  public static Structured.DataStructure buildStructureFromSDMX3(
      String sdmxDSDPath, String structureID) {
    IReadableDataLocation rdl = new ReadableDataLocationTmp(sdmxDSDPath);
    return buildStructureFromSDMX3(rdl, structureID);
  }

  public static Structured.DataStructure buildStructureFromSDMX3(
      InputStream sdmxDSD, String structureID) {
    IReadableDataLocation rdl = new InMemoryReadableDataLocation(sdmxDSD);
    return buildStructureFromSDMX3(rdl, structureID);
  }
}
