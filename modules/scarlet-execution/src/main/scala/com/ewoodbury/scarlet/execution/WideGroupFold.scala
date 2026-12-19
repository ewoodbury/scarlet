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
      val key = WideKeys.keyOf(row, outKeys).getOrElse {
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
        val (out, batch) = WideGroup.aggregate(
          Seq(WideBatch.encode(WidePack.toColumns(rows, fields))),
          fields,
          shape.key,
          shape.measure,
          shape.key2,
          shape.distinct,
          shape.textMin,
        )
        WideBatch.decode(batch, out)
      }

  private def firstIndices(rows: Array[(Long, WideRow)], keys: Vector[Int]): Map[Any, Long] =
    rows.foldLeft(Map.empty[Any, Long]) { (seen, numbered) =>
      WideKeys.keyOf(numbered._2, keys) match
        case Some(key) if !seen.contains(key) => seen.updated(key, numbered._1)
        case _ => seen
    }
