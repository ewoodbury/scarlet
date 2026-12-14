package com.ewoodbury.scarlet.api

import com.ewoodbury.scarlet.core.*

/**
 * The joinagg bridge rewrite: the typed join-then-sum as the wide `JoinedGroup` form.
 *
 * `sumJoinLeft`/`sumJoinRight` is a `LongSum` reduce over a [[JoinSumProjection]] of an int inner
 * join. SQL writes the same query as columns, so `Optimize`'s `JoinedGroup` groups each side by
 * the join key before the join. The typed call writes functions, so it lowers to `JoinProbeSum`
 * and never reaches that rule. This is a pure plan rewrite: it recognises exactly that shape and
 * returns the wide tree `Optimize.simplify` rewrites, with the two side plans as its sources. It
 * builds no plan node, changes no planner, and runs nothing. The lowering bridge in
 * `scarlet-execution` runs this tree behind `ScarletConf.joinAggBridge`, reading a pair source as
 * a two-column wide leaf.
 *
 * A side becomes a two-column `(Int32 k, Int32 v)` leaf, an existing [[Rel.Scan]]. A side's own
 * `filterKeys`/`filterValues` stays in its side plan, untranslated: the closures are not turned
 * into column compares. Only an unhinted inner join of two all-present int-pair sides rewrites; a
 * hint, a broadcast flag, an outer join, a null-capable side, a different reducer, a generic map,
 * or a long or string pair returns [[None]] and keeps today's `JoinProbeSum` route.
 */
@SuppressWarnings(Array("org.wartremover.warts.Any"))
private[scarlet] object JoinAggBridge:

  /**
   * The wide aggregate over the two-column join, and the two side plans in source order, or `None`
   * for anything but the guarded shape.
   */
  def rewrite(plan: Plan[?]): Option[(Rel, Vector[Plan[?]])] =
    plan match
      case Plan.RelOp(
            Rel.Aggregate(_, _, _, Some(AggKind.ReduceByKey(reducer))),
            Vector(Plan.MapOp(join, projection: JoinSumProjection[?])),
          ) if reducer eq LongSum =>
        join match
          case Plan.RelOp(
                Rel.Join(_, _, _, _, broadcast, outer, JoinPlace.Inner, hint),
                Vector(left, right),
              )
              if !outer
                && broadcast.isEmpty
                && hint.isEmpty
                && allPresentIntPairs(left)
                && allPresentIntPairs(right) =>
            Some((wideGroup(projection.column), Vector(left, right)))
          case _ => None
      case _ => None

  /**
   * `Rel.Aggregate` over the two-column inner join, grouped by the join key, summing the measured
   * column. The wide join of two `(k, v)` leaves on key 0 drops the duplicate right key, so the
   * joined row is `(lk, lv, rv)`: the left value is column 1 and the right value is column 2.
   */
  private def wideGroup(column: JoinSumColumn): Rel =
    val measured = column match
      case JoinSumColumn.Left => 1
      case JoinSumColumn.Right => 2
    Rel.Aggregate(
      Rel.Join(
        pairLeaf,
        pairLeaf,
        JoinKey(0),
        JoinKey(0),
        None,
        outer = false,
        JoinPlace.Wide,
        None,
      ),
      Vector(0),
      Vector(Measure.Sum(measured)),
      None,
    )

  /** The two-column `(Int32 k, Int32 v)` leaf a pair side becomes. */
  private val pairLeaf: Rel =
    Rel.Scan(
      Schema(Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int32))),
      None,
    )

  /**
   * True when `plan` is a pair source, possibly under slot or row filters, and every pair under it
   * has a present `Int` key and value. A filter only drops rows, so the base source is the
   * witness. Anything else is `false`.
   */
  private def allPresentIntPairs(plan: Plan[?]): Boolean = plan match
    case source: Plan.Source[?] => presentIntPairSource(source)
    case Plan.FilterOp(child, _) => allPresentIntPairs(child)
    case Plan.RelOp(Rel.FilterOpaque(_, _, Some(_)), Vector(child)) => allPresentIntPairs(child)
    case _ => false

  /**
   * True when `source` is an all-present int-pair source. The `Pairs` descriptor alone is not the
   * witness: `Plan.Source` is public, so a hand-built source can claim it and hold boxed rows with
   * a null key or value. A `Pairs` source counts only when every partition holds the owned
   * `IntPairArrays`, or a row check proves every pair present. An unknown source is checked row by
   * row. Any other descriptor is not int pairs.
   */
  private def presentIntPairSource(source: Plan.Source[?]): Boolean =
    source.descriptor match
      case Plan.SourceDescriptor.Pairs =>
        source.partitions.forall { partition =>
          partition.data match
            case _: IntPairArrays => true
            case data => data.forall(isPresentIntPair)
        }
      case Plan.SourceDescriptor.Unknown =>
        source.partitions.forall(partition => partition.data.forall(isPresentIntPair))
      case _ => false

  /** True when `row` is a pair whose two cells are both a present `Int`. */
  private def isPresentIntPair(row: Any): Boolean = row match
    case pair: Tuple2[?, ?] =>
      isInt(pair.productElement(0)) && isInt(pair.productElement(1))
    case _ => false

  /** True when `cell` is a present `Int`. A null, a `Long`, or a string is `false`. */
  private def isInt(cell: Any): Boolean = cell match
    case _: Int => true
    case _ => false
