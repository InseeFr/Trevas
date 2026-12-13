package fr.insee.vtl.engine.semantics.join;

import static fr.insee.vtl.engine.semantics.join.JoinColumnNames.stripJoinAlias;

import fr.insee.vtl.engine.exceptions.InvalidArgumentException;
import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.model.Positioned;
import fr.insee.vtl.model.Structured.Component;
import fr.insee.vtl.model.Structured.DataStructure;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * VTL join final step: after stripping {@code alias#} prefixes, homonymous non-viral components
 * must raise an error (Reference Manual — join operators, last step).
 */
public final class JoinAliasClash {

  private JoinAliasClash() {}

  /**
   * Ensures that stripping join aliases for the intended output names would not produce duplicate
   * component names. Output names that still contain {@code #} keep their prefix and are skipped.
   */
  public static void assertNoHomonymAfterAliasRemoval(
      DataStructure joinedStructure, List<String> outputColumnNames, Positioned position) {
    Map<String, List<Component>> byBare = new LinkedHashMap<>();
    for (Component component : joinedStructure.componentsInOrder()) {
      String bare = stripJoinAlias(component.getName());
      byBare.computeIfAbsent(bare, ignored -> new ArrayList<>()).add(component);
    }
    for (String outputName : outputColumnNames) {
      // Intentionally keeping a prefixed name (e.g. cross_join identifiers) — no strip clash.
      if (outputName.contains("#")) {
        continue;
      }
      List<Component> sources = byBare.getOrDefault(outputName, List.of());
      List<Component> nonViral = sources.stream().filter(c -> !c.isViralAttribute()).toList();
      if (nonViral.size() <= 1) {
        continue;
      }
      String physical = nonViral.stream().map(Component::getName).collect(Collectors.joining(", "));
      throw new VtlRuntimeException(
          new InvalidArgumentException(
              "join would produce homonymous component '"
                  + outputName
                  + "' after alias removal ("
                  + physical
                  + ")",
              position));
    }
  }
}
