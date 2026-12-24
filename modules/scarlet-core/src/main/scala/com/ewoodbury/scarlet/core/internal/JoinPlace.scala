package com.ewoodbury.scarlet.core.internal

/**
 * Which join a [[Rel.Join]] is.
 *
 * [[JoinPlace.Wide]] is the column join: `outer` still means left outer, and [[JoinHint]] is
 * empty. The other four are typed pair joins. The row scheduler reads the place and the two
 * sources. An outer row join still ignores the hint.
 */
private[scarlet] enum JoinPlace:
  case Wide, Inner, Left, Right, Full

/** Strategy hint on a typed pair join. A wide join leaves this empty. */
private[scarlet] enum JoinHint:
  case ShuffleHash, SortMerge, Broadcast
