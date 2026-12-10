package com.ewoodbury.scarlet.core

/**
 * Which join a [[Rel.Join]] is.
 *
 * [[JoinPlace.Wide]] is the column join: `outer` still means left outer, and [[JoinHint]] is
 * empty. The other four are typed pair joins. The row scheduler rebuilds the existing join op from
 * them, and an outer row join still ignores the hint.
 */
enum JoinPlace:
  case Wide, Inner, Left, Right, Full

/** Strategy hint on a typed pair join. A wide join leaves this empty. */
enum JoinHint:
  case ShuffleHash, SortMerge, Broadcast
