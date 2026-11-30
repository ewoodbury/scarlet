package com.ewoodbury.scarlet.execution

import scala.reflect.ClassTag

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

  /** Pack rows if needed, run the kernel, restore names. */
  def stepPartition(
      part: Partition[WideRow],
      sourceFields: Vector[ColumnField],
      outFields: Vector[ColumnField],
      step: WideColumns => WideColumns,
  ): Partition[WideRow] =
    val columns = part.data match
      case existing: WideColumns => existing
      case other => packed(other.iterator.toVector, sourceFields)
    Partition(relabel(step(columns).rows, outFields))

  def toColumns(rows: Vector[WideRow], fields: Vector[ColumnField]): WideColumns =
    pack(rows, fields, rename = false)

  /** Pack an iterator of rows into columns without holding a second packed copy of the rows. */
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
    val inputs = fields.zip(buffers).map { (field, buffer) => input(field, buffer.result()) }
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

  def relabel(rows: Vector[WideRow], fields: Vector[ColumnField]): Vector[WideRow] =
    rows.map { row =>
      if (row.cells.size != fields.size) then
        throw new IllegalArgumentException(
          s"width ${row.cells.size} does not match schema ${fields.size}",
        )
      WideRow(fields, row.cells)
    }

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
  def gather(inputs: Seq[Partition[_]], schema: Vector[ColumnField]): Gathered =
    val rows = Vector.newBuilder[WideRow]
    var fields = Vector.empty[ColumnField]
    inputs.foreach { part =>
      val partFields = part.data match
        case columns: WideColumns =>
          rows ++= columns.iterator
          columns.fields
        case other =>
          val taken = rowsOf(other).toVector
          rows ++= taken
          taken.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
      if fields.isEmpty then fields = partFields
    }
    Gathered(rows.result(), if fields.nonEmpty then fields else schema)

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
  def fieldsFromParts(parts: Seq[Partition[_]]): Option[Vector[ColumnField]] =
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

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  def numberedGroups(part: Partition[_]): Iterator[(Long, WideRow)] =
    part.data.iterator.map {
      case (index: Long, row: WideRow) => (index, row)
      case other =>
        throw new IllegalStateException(
          s"expected (Long, WideRow), found ${other.getClass.getName}",
        )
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
      input(named, cells)
    }
    WideColumns(inputs)

  private def input(field: ColumnField, cells: Vector[Cell]): WideInput =
    val present = Array.ofDim[Boolean](cells.length)
    def fill[A: ClassTag](read: Cell => Option[A], empty: A): Array[A] =
      val values = new Array[A](cells.length)
      cells.iterator.zipWithIndex.foreach { (cell, row) =>
        read(cell) match
          case Some(value) =>
            present(row) = true
            values(row) = value
          case None =>
            cell match
              case Cell.Null => values(row) = empty
              case other => refuse(field, other)
      }
      values

    field.kind match
      case ColumnKind.Int32 =>
        WideInput.nullableInts(field.name, fill(intCell, 0), present)
      case ColumnKind.Int64 =>
        WideInput.nullableLongs(field.name, fill(longCell, 0L), present)
      case ColumnKind.Float64 =>
        WideInput.nullableDoubles(field.name, fill(doubleCell, 0.0), present)
      case ColumnKind.Float32 =>
        WideInput.nullableFloats(field.name, fill(floatCell, 0.0f), present)
      case ColumnKind.Bool =>
        WideInput.nullableBools(field.name, fill(boolCell, false), present)
      case ColumnKind.Utf8 =>
        WideInput.nullableStrings(field.name, fill(textCell, ""), present)
      case ColumnKind.Decimal(precision, scale) =>
        WideInput.nullableDecimals(field.name, precision, scale, fill(decimalCell, 0L), present)

  private def intCell(cell: Cell): Option[Int] = cell match
    case Cell.Int32(value) => Some(value)
    case _ => None

  private def longCell(cell: Cell): Option[Long] = cell match
    case Cell.Int64(value) => Some(value)
    case _ => None

  private def doubleCell(cell: Cell): Option[Double] = cell match
    case Cell.Float64(value) => Some(value)
    case _ => None

  private def floatCell(cell: Cell): Option[Float] = cell match
    case Cell.Float32(value) => Some(value)
    case _ => None

  private def boolCell(cell: Cell): Option[Boolean] = cell match
    case Cell.Bool(value) => Some(value)
    case _ => None

  private def textCell(cell: Cell): Option[String] = cell match
    case Cell.Utf8(value) => Some(value)
    case _ => None

  private def decimalCell(cell: Cell): Option[Long] = cell match
    case Cell.Decimal(_, _, value) => Some(value)
    case _ => None

  private def refuse(field: ColumnField, cell: Cell): Nothing =
    throw new IllegalArgumentException(s"${field.name} is $cell, expected ${field.kind}")
