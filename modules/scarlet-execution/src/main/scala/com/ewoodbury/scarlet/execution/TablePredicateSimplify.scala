package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.TablePredicate

/**
 * Shrinks a pushed [[TablePredicate]] without changing which rows it keeps, so a scan never
 * evaluates the same test twice: nested `And`/`Or` chains are flattened and deduplicated, and a
 * conjunct shared by every `Or` branch is factored out, `(a AND b) OR (a AND c)` becoming
 * `a AND (b OR c)`. Both rewrites hold under SQL three-valued logic.
 */
private[execution] object TablePredicateSimplify:

  private[execution] def simplify(predicate: TablePredicate): TablePredicate = predicate match
    case TablePredicate.And(_, _) =>
      all(conjuncts(predicate).map(simplify).flatMap(conjuncts), predicate)
    case TablePredicate.Or(_, _) =>
      any(disjuncts(predicate).map(simplify).flatMap(disjuncts), predicate)
    case other => other

  private def conjuncts(predicate: TablePredicate): Vector[TablePredicate] = predicate match
    case TablePredicate.And(left, right) => conjuncts(left) ++ conjuncts(right)
    case other => Vector(other)

  private def disjuncts(predicate: TablePredicate): Vector[TablePredicate] = predicate match
    case TablePredicate.Or(left, right) => disjuncts(left) ++ disjuncts(right)
    case other => Vector(other)

  /** The conjunction of `terms`; `original` stands in for the empty case, which never arises. */
  private def all(terms: Vector[TablePredicate], original: TablePredicate): TablePredicate =
    terms.distinct.reduceLeftOption(TablePredicate.And(_, _)).getOrElse(original)

  /**
   * The disjunction of `branches`. When a branch is nothing but the shared conjuncts, the others
   * only narrow it, so the shared conjuncts alone are the whole disjunction.
   */
  private def any(branches: Vector[TablePredicate], original: TablePredicate): TablePredicate =
    val unique = branches.distinct
    val terms = unique.map(conjuncts)
    val shared = terms.drop(1).foldLeft(terms.take(1).flatten) { (kept, next) =>
      kept.filter(next.contains)
    }
    val rests = terms.map(_.filterNot(shared.contains))
    if shared.isEmpty || unique.sizeIs == 1 then
      unique.reduceLeftOption(TablePredicate.Or(_, _)).getOrElse(original)
    else if rests.exists(_.isEmpty) then all(shared, original)
    else all(shared :+ any(rests.map(all(_, original)), original), original)
