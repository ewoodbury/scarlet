package com.ewoodbury.scarlet.execution.schema

/**
 * Named tag for the physical root [[com.ewoodbury.scarlet.execution.PhysicalPlanner.lower]]
 * returns.
 *
 * Hash aggregates are `IntHashAggregate`, `LongHashAggregate`, and `StringHashAggregate`.
 * `IntLongProjectSum` is the tag stored for an int-long aggregate. An `[Int32, Int64]` child does
 * not imply it. `countByKey` of an int hash join, with no extra exchange, is `CountThroughProbe`.
 * Each sort, group, distinct, and join class has its own case. The distinct class is `Dedupe`.
 * Refuse is not a case. [[PlanInfo.describe]] returns [[scala.None]] when lowering refuses the
 * plan.
 */
private[execution] enum KernelChoice:

  /** Ledger text. The case name, not a generated `toString`. */
  def tag: String = productPrefix

  case IntHashAggregate, LongHashAggregate, StringHashAggregate
  case IntLongProjectSum
  case CountByKey, CountThroughProbe, CountSum
  case JoinProbeSum

  /** The joinagg bridge marker: the typed join-then-sum run as the wide `JoinedGroup` form. */
  case JoinAggBridge
  case SortByIntKey, SortByIntValueDesc, SortByLongKey, SortByStringKey
  case GroupByKey, GroupedDecode
  case Dedupe
  case HashJoin, BroadcastJoin, SortMergeJoin
  case HashLeftOuter, HashRightOuter, HashFullOuter
  case BroadcastLeftOuter, BroadcastRightOuter, BroadcastFullOuter
  case SortMergeLeftOuter, SortMergeRightOuter, SortMergeFullOuter
  case LongHashJoin, LongBroadcastJoin, LongSortMergeJoin
  case LongHashLeftOuter, LongHashRightOuter, LongHashFullOuter
  case LongBroadcastLeftOuter, LongBroadcastRightOuter, LongBroadcastFullOuter
  case LongSortMergeLeftOuter, LongSortMergeRightOuter, LongSortMergeFullOuter
  case StringHashJoin, StringBroadcastJoin, StringSortMergeJoin
  case StringHashLeftOuter, StringHashRightOuter, StringHashFullOuter
  case StringBroadcastLeftOuter, StringBroadcastRightOuter, StringBroadcastFullOuter
  case StringSortMergeLeftOuter, StringSortMergeRightOuter, StringSortMergeFullOuter
  case Scan, Filter, Project, Column, MapValue, IntLongMapValue, MapKey, Pipeline, Union, Exchange
  case SortByLongValueDesc, SortByStringValueDesc
  case IntLongHashAggregate
  case SortByIntLongKey, SortByIntLongValueDesc
  case IntLongHashJoin
  case IntLongHashLeftOuter, IntLongHashRightOuter, IntLongHashFullOuter
  case IntLongBroadcastJoin
  case IntLongBroadcastLeftOuter, IntLongBroadcastRightOuter, IntLongBroadcastFullOuter
  case IntLongSortMergeJoin
  case IntLongSortMergeLeftOuter, IntLongSortMergeRightOuter, IntLongSortMergeFullOuter
  case IntExtremum
