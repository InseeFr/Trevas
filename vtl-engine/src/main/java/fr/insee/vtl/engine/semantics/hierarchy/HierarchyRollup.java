package fr.insee.vtl.engine.semantics.hierarchy;

import fr.insee.vtl.model.Dataset;
import fr.insee.vtl.model.HierarchicalRule;
import fr.insee.vtl.model.HierarchicalRuleset;
import fr.insee.vtl.model.HierarchyContributor;
import fr.insee.vtl.model.InMemoryDataset;
import fr.insee.vtl.model.Structured.Component;
import fr.insee.vtl.model.Structured.DataPoint;
import fr.insee.vtl.model.Structured.DataStructure;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * VTL {@code hierarchy} roll-up: compute parent code items from a hierarchical ruleset.
 *
 * <p>Semantics follow the VTL 2.1 reference manual (mode / input / output). Defaults: input {@code
 * rule}, mode {@code non_null}, output {@code computed}.
 */
public final class HierarchyRollup {

  public enum Mode {
    NON_NULL,
    NON_ZERO,
    PARTIAL_NULL,
    PARTIAL_ZERO,
    ALWAYS_NULL,
    ALWAYS_ZERO;

    static Mode from(String text) {
      if (text == null || text.isBlank()) {
        return NON_NULL;
      }
      return Mode.valueOf(text.trim().toUpperCase());
    }

    boolean missingAsZero() {
      return this == NON_ZERO || this == PARTIAL_ZERO || this == ALWAYS_ZERO;
    }
  }

  public enum InputSource {
    DATASET,
    RULE,
    RULE_PRIORITY;

    static InputSource from(String text) {
      if (text == null || text.isBlank()) {
        return RULE;
      }
      return InputSource.valueOf(text.trim().toUpperCase());
    }
  }

  public enum OutputMode {
    COMPUTED,
    ALL;

    static OutputMode from(String text) {
      if (text == null || text.isBlank()) {
        return COMPUTED;
      }
      return OutputMode.valueOf(text.trim().toUpperCase());
    }
  }

  private HierarchyRollup() {}

  public static Dataset apply(
      Dataset dataset,
      HierarchicalRuleset ruleset,
      String ruleComponent,
      Mode mode,
      InputSource input,
      OutputMode output) {
    DataStructure structure = dataset.getDataStructure();
    Component measure = requireMonoNumericMeasure(structure);
    List<Component> viralAttrs =
        structure.values().stream().filter(Component::isViralAttribute).toList();
    List<String> otherIds =
        structure.getIdentifiers().stream()
            .map(Component::getName)
            .filter(n -> !n.equals(ruleComponent))
            .toList();

    List<HierarchicalRule> equalityRules =
        ruleset.getRules().stream().filter(HierarchicalRule::isEqualityComposition).toList();
    Set<String> ruleParents =
        equalityRules.stream()
            .map(HierarchicalRule::getValueDomainValue)
            .collect(Collectors.toSet());
    List<HierarchicalRule> ordered = topologicalOrder(equalityRules);

    Map<GroupKey, Map<String, Point>> operandByGroup =
        indexOperand(dataset, ruleComponent, otherIds, measure.getName(), viralAttrs);
    List<DataPoint> computedPoints = new ArrayList<>();

    for (Map.Entry<GroupKey, Map<String, Point>> groupEntry : operandByGroup.entrySet()) {
      GroupKey groupKey = groupEntry.getKey();
      Map<String, Point> operandPoints = groupEntry.getValue();
      // Intermediate computed parents (including those later filtered from output).
      Map<String, Point> computed = new LinkedHashMap<>();

      for (HierarchicalRule rule : ordered) {
        Point point =
            evaluateRule(
                rule,
                mode,
                input,
                measure.getType(),
                viralAttrs,
                ruleParents,
                operandPoints,
                computed);
        if (point != null) {
          computed.put(rule.getValueDomainValue(), point);
        }
      }

      for (Map.Entry<String, Point> e : computed.entrySet()) {
        if (!includeInOutput(mode, e.getValue().measure())) {
          continue;
        }
        computedPoints.add(
            toDataPoint(structure, groupKey, otherIds, ruleComponent, e.getKey(), e.getValue()));
      }
    }

    if (output == OutputMode.COMPUTED) {
      return InMemoryDataset.ofDataPoints(computedPoints, structure);
    }
    return unionComputedOverOperand(dataset, structure, ruleComponent, otherIds, computedPoints);
  }

  private static Point evaluateRule(
      HierarchicalRule rule,
      Mode mode,
      InputSource input,
      Class<?> measureType,
      List<Component> viralAttrs,
      Set<String> ruleParents,
      Map<String, Point> operandPoints,
      Map<String, Point> computed) {
    List<ResolvedContributor> resolved = new ArrayList<>();
    for (HierarchyContributor contributor : rule.getContributors()) {
      resolved.add(
          resolveContributor(
              contributor, mode, input, measureType, ruleParents, operandPoints, computed));
    }
    if (!shouldEvaluate(mode, resolved)) {
      return null;
    }
    return new Point(combineMeasures(resolved), combineViralAttributes(viralAttrs, resolved));
  }

  private static ResolvedContributor resolveContributor(
      HierarchyContributor contributor,
      Mode mode,
      InputSource input,
      Class<?> measureType,
      Set<String> ruleParents,
      Map<String, Point> operandPoints,
      Map<String, Point> computed) {
    String code = contributor.code();
    Point fromOperand = operandPoints.get(code);
    boolean hasComputed = computed.containsKey(code);
    Point fromComputed = hasComputed ? computed.get(code) : null;
    boolean definedAsParent = ruleParents.contains(code);

    Point chosen =
        switch (input) {
          case DATASET -> fromOperand;
          case RULE -> definedAsParent ? fromComputed : fromOperand;
          case RULE_PRIORITY -> {
            if (definedAsParent && fromComputed != null && fromComputed.measure() != null) {
              yield fromComputed;
            }
            if (definedAsParent && hasComputed) {
              // Computed exists but measure is NULL -> fall back to operand.
              yield fromOperand != null ? fromOperand : fromComputed;
            }
            yield fromOperand;
          }
        };

    if (chosen == null) {
      Object missingMeasure = mode.missingAsZero() ? zero(measureType) : null;
      return new ResolvedContributor(contributor.sign(), missingMeasure, Map.of(), true);
    }
    return new ResolvedContributor(
        contributor.sign(), chosen.measure(), chosen.attributes(), false);
  }

  private static boolean shouldEvaluate(Mode mode, List<ResolvedContributor> resolved) {
    return switch (mode) {
      case NON_NULL -> resolved.stream().noneMatch(r -> r.missing() || r.measure() == null);
      case NON_ZERO -> resolved.stream().anyMatch(r -> isNonZero(r.measure()));
      case PARTIAL_NULL, PARTIAL_ZERO -> resolved.stream().anyMatch(r -> !r.missing());
      case ALWAYS_NULL, ALWAYS_ZERO -> true;
    };
  }

  private static boolean includeInOutput(Mode mode, Double measure) {
    return switch (mode) {
      case NON_NULL -> measure != null;
      case NON_ZERO -> measure == null || measure != 0d;
      case PARTIAL_NULL, PARTIAL_ZERO, ALWAYS_NULL, ALWAYS_ZERO -> true;
    };
  }

  private static Double combineMeasures(List<ResolvedContributor> resolved) {
    double sum = 0d;
    for (ResolvedContributor r : resolved) {
      if (r.measure() == null) {
        return null;
      }
      sum += r.sign() * r.measure();
    }
    return sum;
  }

  private static Map<String, Object> combineViralAttributes(
      List<Component> viralAttrs, List<ResolvedContributor> resolved) {
    Map<String, Object> result = new HashMap<>();
    for (Component attr : viralAttrs) {
      String name = attr.getName();
      Object chosen = null;
      boolean seen = false;
      for (ResolvedContributor r : resolved) {
        Object value = r.missing() ? null : r.attributes().get(name);
        if (!seen) {
          chosen = value;
          seen = true;
        } else {
          chosen = mergeViral(chosen, value);
        }
      }
      result.put(name, chosen);
    }
    return result;
  }

  /** NULL prevails; otherwise alphabetic / natural order (minimum). */
  @SuppressWarnings({"rawtypes", "unchecked"})
  private static Object mergeViral(Object left, Object right) {
    if (left == null || right == null) {
      return null;
    }
    if (left instanceof Comparable cl
        && right instanceof Comparable cr
        && left.getClass().equals(right.getClass())) {
      return cl.compareTo(cr) <= 0 ? left : right;
    }
    return left;
  }

  private static Component requireMonoNumericMeasure(DataStructure structure) {
    List<Component> measures = structure.getMeasures();
    if (measures.size() != 1) {
      throw new IllegalArgumentException("hierarchy requires a mono-measure dataset");
    }
    Component measure = measures.get(0);
    if (!(Number.class.isAssignableFrom(measure.getType())
        || measure.getType() == Long.class
        || measure.getType() == Double.class)) {
      throw new IllegalArgumentException(
          "hierarchy measure " + measure.getName() + " must be numeric");
    }
    return measure;
  }

  private static List<HierarchicalRule> topologicalOrder(List<HierarchicalRule> rules) {
    Map<String, HierarchicalRule> byParent = new LinkedHashMap<>();
    for (HierarchicalRule rule : rules) {
      byParent.putIfAbsent(rule.getValueDomainValue(), rule);
    }
    Set<String> parents = byParent.keySet();
    Map<String, Set<String>> deps = new HashMap<>();
    for (HierarchicalRule rule : rules) {
      Set<String> needs = new HashSet<>();
      for (HierarchyContributor c : rule.getContributors()) {
        if (parents.contains(c.code()) && !c.code().equals(rule.getValueDomainValue())) {
          needs.add(c.code());
        }
      }
      deps.put(rule.getValueDomainValue(), needs);
    }
    List<HierarchicalRule> ordered = new ArrayList<>();
    Set<String> visited = new HashSet<>();
    Set<String> stack = new HashSet<>();
    for (String parent : byParent.keySet()) {
      visitTopo(parent, byParent, deps, visited, stack, ordered);
    }
    return ordered;
  }

  private static void visitTopo(
      String node,
      Map<String, HierarchicalRule> byParent,
      Map<String, Set<String>> deps,
      Set<String> visited,
      Set<String> stack,
      List<HierarchicalRule> ordered) {
    if (visited.contains(node)) {
      return;
    }
    if (!stack.add(node)) {
      throw new IllegalArgumentException("cyclic hierarchical ruleset at " + node);
    }
    for (String dep : deps.getOrDefault(node, Set.of())) {
      visitTopo(dep, byParent, deps, visited, stack, ordered);
    }
    stack.remove(node);
    visited.add(node);
    HierarchicalRule rule = byParent.get(node);
    if (rule != null) {
      ordered.add(rule);
    }
  }

  private static Map<GroupKey, Map<String, Point>> indexOperand(
      Dataset dataset,
      String ruleComponent,
      List<String> otherIds,
      String measureName,
      List<Component> viralAttrs) {
    Map<GroupKey, Map<String, Point>> groups = new LinkedHashMap<>();
    List<String> viralNames = viralAttrs.stream().map(Component::getName).toList();

    for (DataPoint dp : dataset.getDataPoints()) {
      List<Object> keyVals = new ArrayList<>(otherIds.size());
      for (String id : otherIds) {
        keyVals.add(dp.get(id));
      }
      Object codeObj = dp.get(ruleComponent);
      if (codeObj == null) {
        continue;
      }
      Double measure = toDouble(dp.get(measureName));
      Map<String, Object> attrs = new HashMap<>();
      for (String viral : viralNames) {
        attrs.put(viral, dp.get(viral));
      }
      groups
          .computeIfAbsent(new GroupKey(keyVals), k -> new LinkedHashMap<>())
          .put(codeObj.toString(), new Point(measure, attrs));
    }
    return groups;
  }

  private static DataPoint toDataPoint(
      DataStructure structure,
      GroupKey groupKey,
      List<String> otherIds,
      String ruleComponent,
      String code,
      Point point) {
    Map<String, Object> values = new HashMap<>();
    for (int i = 0; i < otherIds.size(); i++) {
      values.put(otherIds.get(i), groupKey.values().get(i));
    }
    values.put(ruleComponent, code);
    Component measure = structure.getMeasures().get(0);
    values.put(measure.getName(), fromDouble(point.measure(), measure.getType()));
    values.putAll(point.attributes());
    return new DataPoint(structure, values);
  }

  private static Dataset unionComputedOverOperand(
      Dataset operand,
      DataStructure structure,
      String ruleComponent,
      List<String> otherIds,
      List<DataPoint> computedPoints) {
    Set<List<Object>> computedKeys = new HashSet<>();
    for (DataPoint dp : computedPoints) {
      computedKeys.add(keyOf(dp, otherIds, ruleComponent));
    }
    List<DataPoint> result = new ArrayList<>(computedPoints);
    for (DataPoint dp : operand.getDataPoints()) {
      if (!computedKeys.contains(keyOf(dp, otherIds, ruleComponent))) {
        result.add(dp);
      }
    }
    return InMemoryDataset.ofDataPoints(result, structure);
  }

  private static List<Object> keyOf(DataPoint dp, List<String> otherIds, String ruleComponent) {
    List<Object> vals = new ArrayList<>(otherIds.size() + 1);
    for (String id : otherIds) {
      vals.add(dp.get(id));
    }
    vals.add(dp.get(ruleComponent));
    return vals;
  }

  private static boolean isNonZero(Double measure) {
    return measure != null && measure != 0d;
  }

  private static Object zero(Class<?> measureType) {
    if (measureType == Long.class || measureType == Integer.class) {
      return 0L;
    }
    return 0d;
  }

  private static Double toDouble(Object value) {
    if (value == null) {
      return null;
    }
    if (value instanceof Number n) {
      return n.doubleValue();
    }
    throw new IllegalArgumentException("hierarchy measure is not numeric: " + value);
  }

  private static Object fromDouble(Double value, Class<?> measureType) {
    if (value == null) {
      return null;
    }
    if (measureType == Long.class || measureType == Integer.class) {
      return value.longValue();
    }
    return value;
  }

  private record GroupKey(List<Object> values) {}

  private record Point(Double measure, Map<String, Object> attributes) {}

  private record ResolvedContributor(
      int sign, Object rawMeasure, Map<String, Object> attributes, boolean missing) {
    Double measure() {
      return toDouble(rawMeasure);
    }
  }
}
