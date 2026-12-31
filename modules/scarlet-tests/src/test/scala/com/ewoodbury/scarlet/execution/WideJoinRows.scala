package com.ewoodbury.scarlet.execution

import scala.collection.mutable

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * In-memory inner join of wide rows. This is the row oracle for [[WideJoin]].
 *
 * A null key is dropped. A null payload stays. Output is every left column, then every right
 * column except the key. Hash and broadcast name the same multiset: the build is grouped by key,
 * not by shuffle bucket. The caller names the strategy on the plan. A key that is not int or long
 * throws, so a refused columnar plan does not invent a result.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.MutableDataStructures", "org.wartremover.warts.SeqApply"),
)
private[execution] object WideJoinRows:

  def partitions(plan: Plan[Row]): Seq[Partition[Row]] = plan match
    case Plan.RelOp(
          Rel.Join(left, right, leftKey, rightKey, _, false, JoinPlace.Wide, _),
          sources,
        ) =>
      val (leftSources, rightSources) = sources.splitAt(scans(left))
      val (leftFields, leftRows) = materialize(Plan.RelOp(left, leftSources))
      val (rightFields, rightRows) = materialize(Plan.RelOp(right, rightSources))
      joinRows(leftRows, leftFields, rightRows, rightFields, leftKey.ordinal, rightKey.ordinal)
    case other =>
      throw new IllegalArgumentException(
        s"expected a wide join, found ${other.getClass.getSimpleName}",
      )

  private def scans(rel: Rel): Int = rel match
    case Rel.Scan(_, _) => 1
    case Rel.ElemScan(_) => 1
    case Rel.FilterOpaque(input, _, _) => scans(input)
    case Rel.Filter(input, _, _) => scans(input)
    case Rel.Project(input, _, None) => scans(input)
    case Rel.Project(_, _, Some(_)) => 0
    case Rel.Aggregate(input, _, _, _) => scans(input)
    case Rel.Sort(input, _, _) => scans(input)
    case Rel.Limit(input, _, _) => scans(input)
    case Rel.Distinct(input) => scans(input)
    case Rel.Window(input, _, _, _, _) => scans(input)
    case Rel.Unnest(input, _, _, _) => scans(input)
    case Rel.Join(left, right, _, _, _, _, _, _) => scans(left) + scans(right)
    case Rel.Union(left, right) => scans(left) + scans(right)
    case Rel.Intersect(left, right, _) => scans(left) + scans(right)
    case Rel.Except(left, right, _) => scans(left) + scans(right)

  /** Inner join of already-produced rows. Used as the oracle and as the miss-path fallback. */
  private[execution] def joinRows(
      leftRows: Vector[Row],
      leftFields: Vector[ColumnField],
      rightRows: Vector[Row],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
  ): Seq[Partition[Row]] =
    val fields = outputFields(leftFields, rightFields, leftKey, rightKey)
    Seq(Partition(matchRows(leftRows, rightRows, leftKey, rightKey, fields)))

  private[execution] def outputFields(
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
  ): Vector[ColumnField] =
    val leftKind = leftFields.lift(leftKey).map(_.kind).getOrElse {
      throw new IllegalArgumentException(s"left key $leftKey is outside the row")
    }
    val rightKind = rightFields.lift(rightKey).map(_.kind).getOrElse {
      throw new IllegalArgumentException(s"right key $rightKey is outside the row")
    }
    val joinable = (leftKind, rightKind) match
      case (ColumnKind.Int32, ColumnKind.Int32) => true
      case (ColumnKind.Int64, ColumnKind.Int64) => true
      case _ => false
    if !joinable then throw new IllegalArgumentException(s"join keys are $leftKind and $rightKind")
    leftFields ++ rightFields.zipWithIndex.collect {
      case (field, ordinal) if ordinal != rightKey => field
    }

  private def materialize(plan: Plan[Row]): (Vector[ColumnField], Vector[Row]) =
    val parts = ExecutionService.get.executePartitions(plan)
    val fromColumns = parts.iterator.map(_.data).collectFirst { case columns: WideColumns =>
      columns.fields
    }
    val rows = parts.flatMap(_.data).toVector
    val fields = fromColumns
      .orElse(WideFields.known(plan))
      .orElse(rows.headOption.map(_.fields))
      .getOrElse(throw new IllegalArgumentException("wide join has no schema"))
    (fields, rows)

  private def matchRows(
      leftRows: Vector[Row],
      rightRows: Vector[Row],
      leftKey: Int,
      rightKey: Int,
      fields: Vector[ColumnField],
  ): Vector[Row] =
    val build = mutable.HashMap.empty[Cell, List[Vector[Cell]]]
    rightRows.foreach { row =>
      cellAt(row, rightKey) match
        case Cell.Null => ()
        case key =>
          val payload = row.cells.zipWithIndex.collect {
            case (cell, ordinal) if ordinal != rightKey => cell
          }
          build.updateWith(key) {
            case Some(hits) => Some(payload :: hits)
            case None => Some(payload :: Nil)
          }
    }
    val matched = Vector.newBuilder[Row]
    leftRows.foreach { row =>
      cellAt(row, leftKey) match
        case Cell.Null => ()
        case key =>
          build.get(key).foreach { hits =>
            hits.foreach { payload =>
              matched += Row(fields, row.cells ++ payload)
            }
          }
    }
    matched.result()

  private def cellAt(row: Row, ordinal: Int): Cell =
    if (ordinal >= 0 && ordinal < row.cells.size) then row.cells(ordinal)
    else throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")
