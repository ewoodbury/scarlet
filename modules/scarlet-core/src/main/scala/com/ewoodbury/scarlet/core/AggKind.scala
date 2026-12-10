package com.ewoodbury.scarlet.core

/**
 * A typed aggregate stored on [[Rel.Aggregate]].
 *
 * None of these is a wide SQL group. The kind is unset for a group over columns. A reduce keeps
 * its function here so the plan does not need a second node.
 */
enum AggKind:

  case GroupByKey
  case CountByKey
  case ReduceByKey(fn: AnyRef)
  case CountSumInt
  case CountSumLong
  case CountSumString
  case CountSumIntLong
  case Extremum(minimum: Boolean)
