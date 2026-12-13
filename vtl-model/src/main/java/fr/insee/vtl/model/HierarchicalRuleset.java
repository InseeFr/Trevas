package fr.insee.vtl.model;

import java.util.List;

/**
 * Hierarchical rule set
 *
 * <p>The <code>HierarchicalRuleset</code> that contains Rules to be applied to individual
 * Components of a given Data Set in order to make validations or calculations according to
 * hierarchical relationships between the relevant Code Items.
 */
public class HierarchicalRuleset {

  private final List<HierarchicalRule> rules;
  private final String variable;
  private final boolean onValueDomain;
  private final Class<?> errorCodeType;
  private final Class<?> errorLevelType;

  /**
   * Constructor.
   *
   * @param rules List of rules.
   * @param variable Variable or value-domain name from the ruleset signature.
   * @param onValueDomain {@code true} when defined with {@code valuedomain rule …} (the signature
   *     name is not a dataset column; measures come from the operand).
   * @param errorCodeType Type of errorcode
   * @param errorLevelType Type of errorlevel
   */
  public HierarchicalRuleset(
      List<HierarchicalRule> rules,
      String variable,
      boolean onValueDomain,
      Class<?> errorCodeType,
      Class<?> errorLevelType) {
    this.rules = rules;
    this.variable = variable;
    this.onValueDomain = onValueDomain;
    this.errorCodeType = errorCodeType;
    this.errorLevelType = errorLevelType;
  }

  public List<HierarchicalRule> getRules() {
    return rules;
  }

  public String getVariable() {
    return variable;
  }

  /** {@code true} for {@code define hierarchical ruleset … (valuedomain rule …)}. */
  public boolean isOnValueDomain() {
    return onValueDomain;
  }

  public Class<?> getErrorCodeType() {
    return errorCodeType;
  }

  public Class<?> getErrorLevelType() {
    return errorLevelType;
  }
}
