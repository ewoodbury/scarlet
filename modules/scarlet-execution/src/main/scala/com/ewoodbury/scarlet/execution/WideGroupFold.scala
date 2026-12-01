package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{WideBatch, WideGroup}
import com.ewoodbury.scarlet.core.*

/**
 * In-memory numbered-row group fold used by [[WideGroupSpill]]. This is the former Option B fold
 * helper, kept so spill does not depend on the deleted stage DAG.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
  ),
)
private[execution] object WideGroupFold:

  private[execution] def foldNumbered(
      op: WideColumnGroupOp,
      numbered: Array[(Long, WideRow)],
      fields: Vector[ColumnField],
  ): Vector[(Long, WideRow)] =
    val rows = Vector.from(numbered.iterator.map(_._2))
    val firstAt = firstIndices(numbered, op.keys)
    val outKeys = Vector.tabulate(op.keys.size)(identity)
    foldGroups(rows, fields, op.keys, op.measures).map { row =>
      val key = keyOf(row, outKeys).getOrElse {
        throw new IllegalStateException("grouped row has a null key")
      }
      val at = firstAt.getOrElse(
        key,
        throw new IllegalStateException(s"grouped row has no first-seen index for $key"),
      )
      (at, row)
    }

  def refuseIllegal(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Unit =
    if GroupShape.kernel(fields, keys, measures).isDefined ||
      GroupShape.output(fields, keys, measures).isDefined
    then ()
    else
      GroupShape.classic(keys, measures).foreach { shape =>
        com.ewoodbury.scarlet.core.WideAggregate
          .checkSum(fields, shape.key, shape.measure, shape.key2, shape.sum2)
      }
      throw new IllegalArgumentException(
        s"columns $keys of ${fields.map(_.kind)} do not group",
      )

  private def foldGroups(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Vector[WideRow] =
    kernelGroups(rows, fields, keys, measures).getOrElse(listGroups(rows, fields, keys, measures))

  private def listGroups(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Vector[WideRow] =
    GroupShape.output(fields, keys, measures) match
      case Some(out) =>
        GroupList.fold(fields, keys, measures, rows.map(_.cells)).map(cells => WideRow(out, cells))
      case None =>
        GroupShape.classic(keys, measures).foreach { shape =>
          WideAggregate.checkSum(fields, shape.key, shape.measure, shape.key2, shape.sum2)
        }
        throw new IllegalArgumentException(
          s"columns $keys of ${fields.map(_.kind)} do not group",
        )

  private def kernelGroups(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[Vector[WideRow]] =
    if !WidePack.unique(fields) then None
    else
      GroupShape.kernel(fields, keys, measures).map { shape =>
        com.ewoodbury.scarlet.core.WideAggregate
          .checkSum(fields, shape.key, shape.measure, shape.key2, shape.sum2)
        val (out, batch) = WideGroup.aggregate(
          Seq(WideBatch.encode(WidePack.toColumns(rows, fields))),
          fields,
          shape.key,
          shape.measure,
          shape.key2,
          shape.distinct,
          shape.textMin,
          shape.sum2,
        )
        WideBatch.decode(batch, out)
      }

  private def firstIndices(rows: Array[(Long, WideRow)], keys: Vector[Int]): Map[Any, Long] =
    rows.foldLeft(Map.empty[Any, Long]) { (seen, numbered) =>
      keyOf(numbered._2, keys) match
        case Some(key) if !seen.contains(key) => seen.updated(key, numbered._1)
        case _ => seen
    }

  private def keyOf(row: WideRow, keys: Vector[Int]): Option[Any] =
    if keys.isEmpty then Some(())
    else
      val cells = keys.map { ordinal =>
        row.cells.lift(ordinal) match
          case Some(Cell.Null) | None => None
          case Some(cell) => Some(cellValue(cell))
      }
      if cells.exists(_.isEmpty) then None
      else
        val values = cells.collect { case Some(value) => value }
        values match
          case Vector(single) => Some(single)
          case many => Some(many)

  private def cellValue(cell: Cell): Any = cell match
    case Cell.Int32(value) => value
    case Cell.Int64(value) => value
    case Cell.Utf8(value) => value
    case other => other
