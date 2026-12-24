package com.ewoodbury.scarlet.core.internal

/**
 * A typed pair join stored as [[Rel.Join]].
 *
 * [[JoinPlace.Wide]] stays the column join. A typed place keeps the two child plans as the rel
 * sources. The rel's own children are placeholders. The row scheduler and the typed lowering read
 * the sources, and an outer row join still ignores the hint.
 */
private[scarlet] object TypedJoin:

  def plan[A](
      left: Plan[?],
      right: Plan[?],
      place: JoinPlace,
      hint: Option[JoinHint],
  ): Plan[A] =
    Plan.RelOp(
      Rel.Join(
        Rel.ElemScan(),
        Rel.ElemScan(),
        JoinKey(0),
        JoinKey(0),
        None,
        outer = false,
        place,
        hint,
      ),
      Vector(left, right),
    )

  def strategy(hint: Option[JoinHint]): Option[Plan.JoinStrategy] = hint.map {
    case JoinHint.ShuffleHash => Plan.JoinStrategy.ShuffleHash
    case JoinHint.SortMerge => Plan.JoinStrategy.SortMerge
    case JoinHint.Broadcast => Plan.JoinStrategy.Broadcast
  }

  /** The hint a plan-node fixture stored as [[Plan.JoinStrategy]]. */
  def hint(strategy: Option[Plan.JoinStrategy]): Option[JoinHint] = strategy.map {
    case Plan.JoinStrategy.ShuffleHash => JoinHint.ShuffleHash
    case Plan.JoinStrategy.SortMerge => JoinHint.SortMerge
    case Plan.JoinStrategy.Broadcast => JoinHint.Broadcast
  }

  /** A typed inner join. The result type follows the two pair sources. */
  def inner[K, V, W](
      left: Plan[(K, V)],
      right: Plan[(K, W)],
      hint: Option[JoinHint],
  ): Plan[(K, (V, W))] =
    plan(left, right, JoinPlace.Inner, hint)

  /** A typed left outer join. The result type follows the two pair sources. */
  def leftOuter[K, V, W](
      left: Plan[(K, V)],
      right: Plan[(K, W)],
      hint: Option[JoinHint],
  ): Plan[(K, (V, Option[W]))] =
    plan(left, right, JoinPlace.Left, hint)

  /** A typed right outer join. The result type follows the two pair sources. */
  def rightOuter[K, V, W](
      left: Plan[(K, V)],
      right: Plan[(K, W)],
      hint: Option[JoinHint],
  ): Plan[(K, (Option[V], W))] =
    plan(left, right, JoinPlace.Right, hint)

  /** A typed full outer join. The result type follows the two pair sources. */
  def fullOuter[K, V, W](
      left: Plan[(K, V)],
      right: Plan[(K, W)],
      hint: Option[JoinHint],
  ): Plan[(K, (Option[V], Option[W]))] =
    plan(left, right, JoinPlace.Full, hint)
