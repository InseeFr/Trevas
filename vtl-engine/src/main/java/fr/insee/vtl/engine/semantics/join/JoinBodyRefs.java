package fr.insee.vtl.engine.semantics.join;

import static fr.insee.vtl.engine.semantics.join.JoinColumnNames.stripJoinAlias;

import fr.insee.vtl.engine.exceptions.InvalidArgumentException;
import fr.insee.vtl.engine.exceptions.UndefinedVariableException;
import fr.insee.vtl.engine.exceptions.VtlRuntimeException;
import fr.insee.vtl.model.Positioned;
import fr.insee.vtl.model.Structured.Component;
import fr.insee.vtl.model.Structured.DataStructure;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Resolves join-body component references ({@code Me_1} or {@code d2#Me_2}) to physical column
 * names in the virtual join dataset.
 */
public final class JoinBodyRefs {

  private JoinBodyRefs() {}

  /**
   * Resolves a component reference to a physical column name.
   *
   * <p>Accepts bare names and {@code alias#name}. When the component is unique and unprefixed, both
   * {@code name} and {@code alias#name} resolve to the bare physical column.
   */
  public static String resolve(
      DataStructure structure, String ref, Set<String> aliases, Positioned position) {
    if (structure.containsKey(ref)) {
      return ref;
    }

    int hash = ref.indexOf('#');
    if (hash > 0) {
      String alias = ref.substring(0, hash);
      String bare = ref.substring(hash + 1);
      if (!aliases.contains(alias)) {
        throw new VtlRuntimeException(new UndefinedVariableException(ref, position));
      }
      if (structure.containsKey(bare) && ownedByAlias(structure, bare, alias, aliases)) {
        return bare;
      }
      throw new VtlRuntimeException(new UndefinedVariableException(ref, position));
    }

    List<String> candidates = new ArrayList<>();
    for (Component component : structure.componentsInOrder()) {
      if (stripJoinAlias(component.getName()).equals(ref)) {
        candidates.add(component.getName());
      }
    }
    if (candidates.size() == 1) {
      return candidates.get(0);
    }
    if (candidates.size() > 1) {
      throw new VtlRuntimeException(
          new InvalidArgumentException(
              "ambiguous component '" + ref + "' after join; qualify with alias#", position));
    }
    throw new VtlRuntimeException(new UndefinedVariableException(ref, position));
  }

  /**
   * A bare column is owned by {@code alias} when no other join alias has a prefixed column with the
   * same bare name (i.e. the component was unique to that operand and never renamed).
   */
  private static boolean ownedByAlias(
      DataStructure structure, String bare, String alias, Set<String> aliases) {
    for (String other : aliases) {
      if (other.equals(alias)) {
        continue;
      }
      if (structure.containsKey(other + "#" + bare)) {
        return false;
      }
    }
    return true;
  }
}
