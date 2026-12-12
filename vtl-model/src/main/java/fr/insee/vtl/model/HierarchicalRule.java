package fr.insee.vtl.model;

import java.util.List;

/**
 * Hierarchical rule
 *
 * <p>The <code>HierarchicalRule</code> represent a single hierarchical rule
 */
public class HierarchicalRule {

  private final String name;
  private final String valueDomainValue;
  private final String comparisonOperator;
  private final ResolvableExpression expression;
  private final ResolvableExpression leftExpression;
  private final ResolvableExpression rightExpression;
  private final List<String> codeItems;
  private final List<HierarchyContributor> contributors;
  private final ResolvableExpression errorCodeExpression;
  private final ResolvableExpression errorLevelExpression;

  /**
   * Constructor.
   *
   * @param name name of the rule
   * @param valueDomainValue left-hand side code item (parent for roll-up)
   * @param comparisonOperator comparison token ({@code =}, {@code >=}, …); null means {@code =}
   * @param expression VTL expression to eval for validation
   * @param codeItems Code items composing expression (LHS + RHS codes)
   * @param contributors RHS codes with signs for hierarchical aggregation
   * @param errorCodeExpression resolvable expression for the error code
   * @param errorLevelExpression resolvable expression for the error level (severity)
   */
  public HierarchicalRule(
      String name,
      String valueDomainValue,
      String comparisonOperator,
      ResolvableExpression expression,
      ResolvableExpression leftExpression,
      ResolvableExpression rightExpression,
      List<String> codeItems,
      List<HierarchyContributor> contributors,
      ResolvableExpression errorCodeExpression,
      ResolvableExpression errorLevelExpression) {
    this.name = name;
    this.valueDomainValue = valueDomainValue;
    this.comparisonOperator = comparisonOperator;
    this.expression = expression;
    this.leftExpression = leftExpression;
    this.rightExpression = rightExpression;
    this.codeItems = codeItems;
    this.contributors = contributors;
    this.errorCodeExpression = errorCodeExpression;
    this.errorLevelExpression = errorLevelExpression;
  }

  public String getName() {
    return name;
  }

  public String getValueDomainValue() {
    return valueDomainValue;
  }

  /** Comparison operator text, or {@code null} when omitted in the ruleset (means {@code =}). */
  public String getComparisonOperator() {
    return comparisonOperator;
  }

  /** True when this rule defines an equality composition usable by {@code hierarchy} roll-up. */
  public boolean isEqualityComposition() {
    return comparisonOperator == null || "=".equals(comparisonOperator);
  }

  public ResolvableExpression getExpression() {
    return expression;
  }

  public ResolvableExpression getLeftExpression() {
    return leftExpression;
  }

  public ResolvableExpression getRightExpression() {
    return rightExpression;
  }

  public List<String> getCodeItems() {
    return codeItems;
  }

  public List<HierarchyContributor> getContributors() {
    return contributors;
  }

  public ResolvableExpression getErrorCodeExpression() {
    return errorCodeExpression;
  }

  public ResolvableExpression getErrorLevelExpression() {
    return errorLevelExpression;
  }
}
