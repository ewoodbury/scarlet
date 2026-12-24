package com.ewoodbury.scarlet.core.internal

/**
 * A typed aggregate stored on [[Rel.Aggregate]].
 *
 * None of these is a wide SQL group. The kind is unset for a group over columns. A reduce keeps
 * its function here so the plan does not need a second node.
 */
private[scarlet] enum AggKind:

  case GroupByKey

  // A physical tag only: no plan carries a kinded count, the typed count being the kindless
  // group SQL writes. PlanAggregate and PlanJoin build it for the unmigrated count families.
  case CountByKey
  case ReduceByKey(fn: AnyRef)
