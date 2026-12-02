package com.ewoodbury.scarlet.execution

import scala.collection.mutable

import com.ewoodbury.scarlet.core.*

/**
 * In-memory inner join of wide rows. This is the row oracle for [[WideJoin]].
 *
 * A null key is dropped. A null payload stays. Output is every left column, then every right
 * column except the key. Hash and broadcast name the same multiset: the build is grouped by key,
 * not by shuffle bucket. The caller names the strategy on the plan. A key that is not int or long
 * throws, so a refused columnar plan does not invent a result. A left outer join keeps each
 * unmatched left row once. A missing partner is null. A stored zero stays present.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.MutableDataStructures", "org.wartremover.warts.SeqApply"),
)
private[execution] object WideJoinRows:

  def partitions(join: Plan.WideJoinOp): Seq[Partition[WideRow]] =
    val (leftFields, leftRows) = materialize(join.left)
    val (rightFields, rightRows) = materialize(join.right)
    joinRows(
      leftRows,
      leftFields,
      rightRows,
      rightFields,
      join.leftKey.ordinal,
      join.rightKey.ordinal,
    )

  def leftPartitions(join: Plan.WideLeftJoinOp): Seq[Partition[WideRow]] =
    val (leftFields, leftRows) = materialize(join.left)
    val (rightFields, rightRows) = materialize(join.right)
    leftJoinRows(
      leftRows,
      leftFields,
      rightRows,
      rightFields,
      join.leftKey.ordinal,
      join.rightKey.ordinal,
    )

  /** Inner join of already-produced rows. Used as the oracle and as the miss-path fallback. */
  private[execution] def joinRows(
      leftRows: Vector[WideRow],
      leftFields: Vector[ColumnField],
      rightRows: Vector[WideRow],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
  ): Seq[Partition[WideRow]] =
    val fields = outputFields(leftFields, rightFields, leftKey, rightKey)
    Seq(Partition(matchRows(leftRows, rightRows, leftKey, rightKey, fields)))

  /** Left outer join of already-produced rows. */
  private[execution] def leftJoinRows(
      leftRows: Vector[WideRow],
      leftFields: Vector[ColumnField],
      rightRows: Vector[WideRow],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
  ): Seq[Partition[WideRow]] =
    val fields = outputFields(leftFields, rightFields, leftKey, rightKey)
    Seq(Partition(keepLeft(leftRows, rightRows, leftKey, rightKey, fields)))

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

  private def materialize(plan: Plan[WideRow]): (Vector[ColumnField], Vector[WideRow]) =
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
      leftRows: Vector[WideRow],
      rightRows: Vector[WideRow],
      leftKey: Int,
      rightKey: Int,
      fields: Vector[ColumnField],
  ): Vector[WideRow] =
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
    val matched = Vector.newBuilder[WideRow]
    leftRows.foreach { row =>
      cellAt(row, leftKey) match
        case Cell.Null => ()
        case key =>
          build.get(key).foreach { hits =>
            hits.foreach { payload =>
              matched += WideRow(fields, row.cells ++ payload)
            }
          }
    }
    matched.result()

  private def keepLeft(
      leftRows: Vector[WideRow],
      rightRows: Vector[WideRow],
      leftKey: Int,
      rightKey: Int,
      fields: Vector[ColumnField],
  ): Vector[WideRow] =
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
    val matched = Vector.newBuilder[WideRow]
    leftRows.foreach { row =>
      cellAt(row, leftKey) match
        case Cell.Null => ()
        case key =>
          build.get(key) match
            case Some(hits) =>
              hits.foreach { payload =>
                matched += WideRow(fields, row.cells ++ payload)
              }
            case None =>
              val missing = Vector.fill(fields.size - row.cells.size)(Cell.Null)
              matched += WideRow(fields, row.cells ++ missing)
    }
    matched.result()

  private def cellAt(row: WideRow, ordinal: Int): Cell =
    if (ordinal >= 0 && ordinal < row.cells.size) then row.cells(ordinal)
    else throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")
