package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.Reservation

/** A build side hashed once and probed from many probe batches. */
private[columnar] sealed trait JoinIndex

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object JoinIndex:
  private final case class LongIndex(build: LongHashJoin.BuildOnce) extends JoinIndex
  private final case class IntIndex(build: HashJoin.BuildOnce) extends JoinIndex
  private final case class DecimalIndex(build: DecimalHashJoin.BuildOnce) extends JoinIndex
  private final case class PairIndex(build: LongHashJoin.BuildOnce, second: Int) extends JoinIndex
  private case object FallbackIndex extends JoinIndex

  /** `second` is another pair of keys that match in every row the caller will keep. */
  private[columnar] def of(
      build: ColumnBatch,
      buildKey: Int,
      kind: ColumnKind,
      second: Option[(Int, Int)],
      held: Reservation = new Reservation(None),
  ): JoinIndex =
    val both = second.flatMap { (probeAt, buildAt) =>
      JoinKeys.packed(build, buildKey, buildAt, held).map(PairIndex(_, probeAt))
    }
    both.getOrElse(singleIndex(build, buildKey, kind, held))

  /** `held` gets the bytes of the index before it is made. */
  private def singleIndex(
      build: ColumnBatch,
      buildKey: Int,
      kind: ColumnKind,
      held: Reservation,
  ): JoinIndex =
    kind match
      case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time =>
        LongIndex(LongHashJoin.buildOnce(JoinKeys.long(build, buildKey, kind), held))
      case ColumnKind.Int32 | ColumnKind.Date =>
        held.add(HashJoin.retainedBuildBytes(build.length))
        val side = WideJoin.indexed(build, buildKey, kind)
        IntIndex(HashJoin.buildOnce(ColumnHash.int32At(side, 0), ColumnHash.int32At(side, 1)))
      case ColumnKind.Decimal(_, _) =>
        held.add(LongHashJoin.retainedBuildBytes(build.length))
        val side = WideJoin.indexed(build, buildKey, kind)
        DecimalIndex(
          DecimalHashJoin.buildOnce(ColumnHash.decimalAt(side, 0), ColumnHash.int64At(side, 1)),
        )
      case _ => FallbackIndex

  /** The matching rows: of the build side, of the probe side, and how many. */
  private[columnar] def matches(
      probe: ColumnBatch,
      index: JoinIndex,
      build: ColumnBatch,
      probeKey: Int,
      buildKey: Int,
      kind: ColumnKind,
  ): (Array[Int], Array[Int], Int) =
    index match
      case PairIndex(table, second) =>
        table.writeIndices(JoinKeys.pairs(probe, probeKey, second))
      case LongIndex(table) =>
        table.writeIndices(JoinKeys.long(probe, probeKey, kind))
      case IntIndex(table) =>
        val side = WideJoin.indexed(probe, probeKey, kind)
        joinedIndices(
          table.write(ColumnHash.int32At(side, 0), ColumnHash.int32At(side, 1)),
          decimal = false,
        )
      case DecimalIndex(table) =>
        val side = WideJoin.indexed(probe, probeKey, kind)
        joinedIndices(
          table.write(ColumnHash.decimalAt(side, 0), ColumnHash.int64At(side, 1)),
          decimal = true,
        )
      case FallbackIndex =>
        kind match
          case ColumnKind.Binary => WideJoinMatches.binaryMatches(probe, build, probeKey, buildKey)
          case ColumnKind.Uuid => WideJoinMatches.uuidMatches(probe, build, probeKey, buildKey)
          case other =>
            throw new IllegalArgumentException(
              "wide join key must be int, long, decimal, date, timestamp, time, binary, " +
                s"or uuid, found $other",
            )

  private def joinedIndices(joined: ColumnBatch, decimal: Boolean): (Array[Int], Array[Int], Int) =
    val matched = joined.length
    val buildRows = new Array[Int](matched)
    val probeRows = new Array[Int](matched)
    if (decimal) then
      val foundBuild = ColumnHash.int64At(joined, 1).values
      val foundProbe = ColumnHash.int64At(joined, 2).values
      var row = 0
      while (row < matched) {
        buildRows(row) = foundBuild(row).toInt
        probeRows(row) = foundProbe(row).toInt
        row += 1
      }
    else
      val foundBuild = ColumnHash.int32At(joined, 1).values
      val foundProbe = ColumnHash.int32At(joined, 2).values
      var row = 0
      while (row < matched) {
        buildRows(row) = foundBuild(row)
        probeRows(row) = foundProbe(row)
        row += 1
      }
    (buildRows, probeRows, matched)
