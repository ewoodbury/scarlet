package com.ewoodbury.scarlet.execution

/**
 * Wide join strategy and side.
 *
 * The physical node is one [[PhysicalOp.WideJoin]]. The tag keeps every pinned shape string, and
 * the two predicates are the only differences the stage and planner read.
 *
 * This is top-level rather than a member of `PhysicalOp` because an enum case cannot name a type
 * declared in the companion object.
 */
enum WideJoinKind:
  case HashInner, BroadcastInner, HashLeft, BroadcastLeft

  /** True for a broadcast build. */
  def broadcast: Boolean = this match
    case BroadcastInner | BroadcastLeft => true
    case HashInner | HashLeft => false

  /** True for a left outer join. */
  def outer: Boolean = this match
    case HashLeft | BroadcastLeft => true
    case HashInner | BroadcastInner => false

  /** The physical shape name this kind prints. */
  def tag: String = this match
    case HashInner => "WideHashJoin"
    case BroadcastInner => "WideBroadcastJoin"
    case HashLeft => "WideHashLeftJoin"
    case BroadcastLeft => "WideBroadcastLeftJoin"
