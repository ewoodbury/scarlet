package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.Plan
import com.ewoodbury.scarlet.execution.schema.{ColumnType, KernelChoice}

/**
 * Which existing join class two children use.
 *
 * The family is the key [[ColumnType]] on both children. [[PhysicalOp.Kind]] does not pick it.
 * [[ColumnType.Int64]] with [[PhysicalOp.Kind.Pairs]] is the long class. The strategy hint selects
 * hash, broadcast, or sort-merge inside that family. Inner, left, right, and full each keep the
 * class they already have. A non-pair kind, including an outer result, disagreeing keys, and a key
 * with no join class are [[scala.None]]. No join class is deleted.
 * [[com.ewoodbury.scarlet.execution.schema.Describe.tag]] is not read.
 */
private[execution] object JoinClass:

  /** Inner join, or the outer side the kernels already build. */
  private[execution] enum Place:
    case Inner, Left, Right, Full

  private enum Family:
    case IntKey, LongKey, StringKey

  private enum Hint:
    case Hash, Broadcast, SortMerge

  /**
   * Join class for `leftKey` and `rightKey`.
   *
   * `kind` admits a pair the kernels already run. It does not select int, long, or string.
   * `strategy` is the hint those joins already honor. `place` is inner or an outer side.
   */
  private[execution] def choose(
      leftKey: ColumnType,
      rightKey: ColumnType,
      kind: PhysicalOp.Kind,
      strategy: Option[Plan.JoinStrategy],
      place: Place,
  ): Option[KernelChoice] =
    if !PairKinds.accepts(kind) || !agreed(leftKey, rightKey) then None
    else family(leftKey).map(keyFamily => node(keyFamily, hint(strategy), place))

  /** Physical node for a class [[choose]] returned. A non-join tag is [[scala.None]]. */
  private[execution] def build(
      choice: KernelChoice,
      left: PhysicalOp,
      right: PhysicalOp,
      hint: Option[Plan.JoinStrategy],
  ): Option[PhysicalOp] =
    JoinNode.node(choice, left, right, hint)

  /**
   * Join of two int-long pairs. The caller already checked both children.
   *
   * No hint and shuffle-hash use the hash nodes. Broadcast and sort-merge use their own nodes.
   * This is not [[choose]]: an `Int32` key on [[PhysicalOp.Kind.Pairs]] would build the int hash
   * join and read the long as an int.
   */
  private[execution] def intLongInner(
      strategy: Option[Plan.JoinStrategy],
      place: Place,
  ): Option[KernelChoice] =
    (hint(strategy), place) match
      case (Hint.Hash, Place.Inner) => Some(KernelChoice.IntLongHashJoin)
      case (Hint.Hash, Place.Left) => Some(KernelChoice.IntLongHashLeftOuter)
      case (Hint.Hash, Place.Right) => Some(KernelChoice.IntLongHashRightOuter)
      case (Hint.Hash, Place.Full) => Some(KernelChoice.IntLongHashFullOuter)
      case (Hint.Broadcast, Place.Inner) => Some(KernelChoice.IntLongBroadcastJoin)
      case (Hint.Broadcast, Place.Left) => Some(KernelChoice.IntLongBroadcastLeftOuter)
      case (Hint.Broadcast, Place.Right) => Some(KernelChoice.IntLongBroadcastRightOuter)
      case (Hint.Broadcast, Place.Full) => Some(KernelChoice.IntLongBroadcastFullOuter)
      case (Hint.SortMerge, Place.Inner) => Some(KernelChoice.IntLongSortMergeJoin)
      case (Hint.SortMerge, Place.Left) => Some(KernelChoice.IntLongSortMergeLeftOuter)
      case (Hint.SortMerge, Place.Right) => Some(KernelChoice.IntLongSortMergeRightOuter)
      case (Hint.SortMerge, Place.Full) => Some(KernelChoice.IntLongSortMergeFullOuter)

  private def agreed(left: ColumnType, right: ColumnType): Boolean = (left, right) match
    case (ColumnType.Int32, ColumnType.Int32) | (ColumnType.Int64, ColumnType.Int64) |
        (ColumnType.Float64, ColumnType.Float64) | (ColumnType.Bool, ColumnType.Bool) |
        (ColumnType.Utf8Dict, ColumnType.Utf8Dict) =>
      true
    case _ => false

  /** Key families that already have a join class. Float and bool do not. */
  private def family(key: ColumnType): Option[Family] = key match
    case ColumnType.Int32 => Some(Family.IntKey)
    case ColumnType.Int64 => Some(Family.LongKey)
    case ColumnType.Utf8Dict => Some(Family.StringKey)
    case ColumnType.Float64 | ColumnType.Bool | ColumnType.Float32 => None

  /** No hint and shuffle-hash are the hash class. Broadcast and sort-merge stay separate. */
  private def hint(strategy: Option[Plan.JoinStrategy]): Hint = strategy match
    case None | Some(Plan.JoinStrategy.ShuffleHash) => Hint.Hash
    case Some(Plan.JoinStrategy.Broadcast) => Hint.Broadcast
    case Some(Plan.JoinStrategy.SortMerge) => Hint.SortMerge

  private def node(keyFamily: Family, hint: Hint, place: Place): KernelChoice =
    (keyFamily, hint, place) match
      case (Family.IntKey, Hint.Hash, Place.Inner) => KernelChoice.HashJoin
      case (Family.IntKey, Hint.Broadcast, Place.Inner) => KernelChoice.BroadcastJoin
      case (Family.IntKey, Hint.SortMerge, Place.Inner) => KernelChoice.SortMergeJoin
      case (Family.IntKey, Hint.Hash, Place.Left) => KernelChoice.HashLeftOuter
      case (Family.IntKey, Hint.Hash, Place.Right) => KernelChoice.HashRightOuter
      case (Family.IntKey, Hint.Hash, Place.Full) => KernelChoice.HashFullOuter
      case (Family.IntKey, Hint.Broadcast, Place.Left) => KernelChoice.BroadcastLeftOuter
      case (Family.IntKey, Hint.Broadcast, Place.Right) => KernelChoice.BroadcastRightOuter
      case (Family.IntKey, Hint.Broadcast, Place.Full) => KernelChoice.BroadcastFullOuter
      case (Family.IntKey, Hint.SortMerge, Place.Left) => KernelChoice.SortMergeLeftOuter
      case (Family.IntKey, Hint.SortMerge, Place.Right) => KernelChoice.SortMergeRightOuter
      case (Family.IntKey, Hint.SortMerge, Place.Full) => KernelChoice.SortMergeFullOuter
      case (Family.LongKey, Hint.Hash, Place.Inner) => KernelChoice.LongHashJoin
      case (Family.LongKey, Hint.Broadcast, Place.Inner) => KernelChoice.LongBroadcastJoin
      case (Family.LongKey, Hint.SortMerge, Place.Inner) => KernelChoice.LongSortMergeJoin
      case (Family.LongKey, Hint.Hash, Place.Left) => KernelChoice.LongHashLeftOuter
      case (Family.LongKey, Hint.Hash, Place.Right) => KernelChoice.LongHashRightOuter
      case (Family.LongKey, Hint.Hash, Place.Full) => KernelChoice.LongHashFullOuter
      case (Family.LongKey, Hint.Broadcast, Place.Left) => KernelChoice.LongBroadcastLeftOuter
      case (Family.LongKey, Hint.Broadcast, Place.Right) => KernelChoice.LongBroadcastRightOuter
      case (Family.LongKey, Hint.Broadcast, Place.Full) => KernelChoice.LongBroadcastFullOuter
      case (Family.LongKey, Hint.SortMerge, Place.Left) => KernelChoice.LongSortMergeLeftOuter
      case (Family.LongKey, Hint.SortMerge, Place.Right) => KernelChoice.LongSortMergeRightOuter
      case (Family.LongKey, Hint.SortMerge, Place.Full) => KernelChoice.LongSortMergeFullOuter
      case (Family.StringKey, Hint.Hash, Place.Inner) => KernelChoice.StringHashJoin
      case (Family.StringKey, Hint.Broadcast, Place.Inner) => KernelChoice.StringBroadcastJoin
      case (Family.StringKey, Hint.SortMerge, Place.Inner) => KernelChoice.StringSortMergeJoin
      case (Family.StringKey, Hint.Hash, Place.Left) => KernelChoice.StringHashLeftOuter
      case (Family.StringKey, Hint.Hash, Place.Right) => KernelChoice.StringHashRightOuter
      case (Family.StringKey, Hint.Hash, Place.Full) => KernelChoice.StringHashFullOuter
      case (Family.StringKey, Hint.Broadcast, Place.Left) =>
        KernelChoice.StringBroadcastLeftOuter
      case (Family.StringKey, Hint.Broadcast, Place.Right) =>
        KernelChoice.StringBroadcastRightOuter
      case (Family.StringKey, Hint.Broadcast, Place.Full) =>
        KernelChoice.StringBroadcastFullOuter
      case (Family.StringKey, Hint.SortMerge, Place.Left) =>
        KernelChoice.StringSortMergeLeftOuter
      case (Family.StringKey, Hint.SortMerge, Place.Right) =>
        KernelChoice.StringSortMergeRightOuter
      case (Family.StringKey, Hint.SortMerge, Place.Full) =>
        KernelChoice.StringSortMergeFullOuter
