package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/**
 * Packs wide rows into [[WideColumns]] for a stage task, then restores the caller's names.
 * Duplicate names are legal on a joined row, so packed columns use `c$ordinal` and the original
 * schema is written back on the way out.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"),
)
private[execution] object WidePack:

  def toColumns(rows: Vector[WideRow], fields: Vector[ColumnField]): WideColumns =
    pack(rows, fields, rename = false)

  /** Pack an iterator of rows into columns without holding a second packed copy of the rows. */
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  def toColumns(rows: Iterator[WideRow], fields: Vector[ColumnField]): WideColumns =
    val buffers = fields.map(_ => Vector.newBuilder[Cell])
    rows.foreach { row =>
      var ordinal = 0
      while ordinal < fields.size do
        val cell = row.cells.lift(ordinal).getOrElse {
          throw new IllegalArgumentException(
            s"column $ordinal outside width ${row.cells.size}",
          )
        }
        val _ = buffers(ordinal) += cell
        ordinal += 1
    }
    val inputs =
      fields.zip(buffers).map { (field, buffer) => WideInput.ofCells(field, buffer.result()) }
    WideColumns(inputs)

  /** Unique-name columns for a kernel: original names when they are unique, else `c$ordinal`. */
  def columns(rows: Vector[WideRow], fields: Vector[ColumnField]): WideColumns =
    if unique(fields) then toColumns(rows, fields) else packed(rows, fields)

  def unique(fields: Vector[ColumnField]): Boolean =
    val names = fields.map(_.name)
    names.size == names.distinct.size

  /** Pack with a unique `c$ordinal` name so colliding output names can use a kernel. */
  def packed(rows: Vector[WideRow], fields: Vector[ColumnField]): WideColumns =
    pack(rows, fields, rename = true)

  def checked(spec: Vector[(Int, String)]): Unit =
    require(spec.nonEmpty, "project needs a column")
    val names = spec.map(_._2)
    require(names.forall(_.nonEmpty), "column name must not be empty")
    require(names.distinct.size == names.size, "column names must be unique")
    val ordinals = spec.map(_._1)
    require(ordinals.distinct.size == ordinals.size, "project ordinals must be unique")

  /** Drop, reorder, or rename columns of one already-produced partition. */
  def keep(part: Partition[WideRow], spec: Vector[(Int, String)]): Partition[WideRow] =
    part.data match
      case columns: WideColumns => Partition(columns.project(spec))
      case other => Partition(other.iterator.toVector.map(row => project(row, spec)))

  private def project(row: WideRow, spec: Vector[(Int, String)]): WideRow =
    WideRow(
      spec.map { (ordinal, name) => fieldAt(row, ordinal).copy(name = name) },
      spec.map { (ordinal, _) => cellAt(row, ordinal) },
    )

  private def fieldAt(row: WideRow, ordinal: Int): ColumnField =
    row.fields.lift(ordinal).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.fields.size}")
    }

  private def cellAt(row: WideRow, ordinal: Int): Cell =
    row.cells.lift(ordinal).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")
    }

  final case class Gathered(rows: Vector[WideRow], fields: Vector[ColumnField])

  /** Concatenate child partitions, keeping the first non-empty schema, else `schema`. */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  def gather(inputs: Seq[Partition[?]], schema: Vector[ColumnField]): Gathered =
    val (chunks, foundFields) =
      inputs.foldLeft((Vector.empty[Vector[WideRow]], Vector.empty[ColumnField])) {
        case ((acc, fields), part) =>
          val (chunk, partFields) = part.data match
            case columns: WideColumns => (columns.iterator.toVector, columns.fields)
            case other =>
              val taken = rowsOf(other).toVector
              (taken, taken.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField]))
          (acc :+ chunk, if fields.nonEmpty then fields else partFields)
      }
    Gathered(chunks.flatten, if foundFields.nonEmpty then foundFields else schema)

  def columnsOf(rows: Vector[WideRow], fields: Vector[ColumnField]): Seq[Partition[WideRow]] =
    if rows.isEmpty then empty(fields)
    else
      val schema =
        if fields.nonEmpty then fields
        else rows.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
      if unique(schema) then Seq(Partition(toColumns(rows, schema)))
      else Seq(Partition(rows))

  def empty(fields: Vector[ColumnField]): Seq[Partition[WideRow]] =
    if fields.isEmpty || !unique(fields) then Seq(Partition(Vector.empty[WideRow]))
    else Seq(Partition(toColumns(Vector.empty, fields)))

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  def rowsOf(data: Iterable[?]): Iterator[WideRow] =
    data.iterator.flatMap {
      case row: WideRow => Some(row)
      case _ => None
    }

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  def fieldsFromParts(parts: Seq[Partition[?]]): Option[Vector[ColumnField]] =
    parts.iterator
      .map(_.data)
      .collectFirst {
        case columns: WideColumns if columns.fields.nonEmpty => columns.fields
      }
      .orElse {
        parts.iterator
          .flatMap(part => part.data.iterator)
          .collectFirst {
            case row: WideRow if row.fields.nonEmpty => row.fields
          }
      }

  private def pack(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      rename: Boolean,
  ): WideColumns =
    val inputs = fields.zipWithIndex.map { (field, ordinal) =>
      val cells = rows.map { row =>
        row.cells.lift(ordinal).getOrElse {
          throw new IllegalArgumentException(
            s"column $ordinal outside width ${row.cells.size}",
          )
        }
      }
      val named = if rename then field.copy(name = s"c$ordinal") else field
      WideInput.ofCells(named, cells)
    }
    WideColumns(inputs)
