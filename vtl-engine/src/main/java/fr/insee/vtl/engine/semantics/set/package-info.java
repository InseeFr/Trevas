/**
 * VTL set operators ({@code union}, {@code intersect}, {@code setdiff}, {@code symdiff}).
 *
 * <p>Executors orchestrate structure checks and {@link fr.insee.vtl.model.ProcessingEngine} calls;
 * {@link fr.insee.vtl.engine.visitors.expression.functions.SetFunctionsVisitor} dispatches
 * operands.
 */
package fr.insee.vtl.engine.semantics.set;
