package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Packs wide rows into [[WideColumns]] for a stage task, then restores the caller's names.
 * Duplicate names are legal on a joined row, so packed columns use `c$ordinal` and the original
 * schema is written back on the way out.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"),
)
private[execution] object WidePack:

  def toColumns(rows: Vector[Row], fields: Vector[ColumnField]): WideColumns =
    pack(rows, fields, rename = false)

  /** Pack an iterator of rows into columns without building a `Cell` vector per column. */
  def toColumns(rows: Iterator[Row], fields: Vector[ColumnField]): WideColumns =
    pack(rows.toVector, fields, rename = false)

  /** Unique-name columns for a kernel: original names when they are unique, else `c$ordinal`. */
  def columns(rows: Vector[Row], fields: Vector[ColumnField]): WideColumns =
    if unique(fields) then toColumns(rows, fields) else packed(rows, fields)

  def unique(fields: Vector[ColumnField]): Boolean =
    val names = fields.map(_.name)
    names.size == names.distinct.size

  /** Pack with a unique `c$ordinal` name so colliding output names can use a kernel. */
  def packed(rows: Vector[Row], fields: Vector[ColumnField]): WideColumns =
    pack(rows, fields, rename = true)

  /** Two columns may have one name, as those of the two sides of a join do. */
  def checked(spec: Vector[(Int, String)]): Unit =
    require(spec.nonEmpty, "project needs a column")
    require(spec.forall(_._2.nonEmpty), "column name must not be empty")
    val ordinals = spec.map(_._1)
    require(ordinals.distinct.size == ordinals.size, "project ordinals must be unique")

  /** Drop, reorder, or rename columns of one already-produced partition. */
  def keep(part: Partition[Row], spec: Vector[(Int, String)]): Partition[Row] =
    part.data match
      case columns: WideColumns => Partition(columns.project(spec))
      case other => Partition(other.iterator.toVector.map(row => project(row, spec)))

  private def project(row: Row, spec: Vector[(Int, String)]): Row =
    Row(
      spec.map { (ordinal, name) => fieldAt(row, ordinal).copy(name = name) },
      spec.map { (ordinal, _) => cellAt(row, ordinal) },
    )

  private def fieldAt(row: Row, ordinal: Int): ColumnField = at(row.fields, ordinal)

  private def cellAt(row: Row, ordinal: Int): Cell = at(row.cells, ordinal)

  private def at[A](values: Vector[A], ordinal: Int): A =
    values.lift(ordinal).getOrElse {
      throw ScarletFailure.user(s"column $ordinal outside width ${values.size}")
    }

  final case class Gathered(rows: Vector[Row], fields: Vector[ColumnField])

  /** Concatenate child partitions, keeping the first non-empty schema, else `schema`. */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  def gather(inputs: Seq[Partition[?]], schema: Vector[ColumnField]): Gathered =
    val (chunks, foundFields) =
      inputs.foldLeft((Vector.empty[Vector[Row]], Vector.empty[ColumnField])) {
        case ((acc, fields), part) =>
          val (chunk, partFields) = part.data match
            case columns: WideColumns => (columns.iterator.toVector, columns.fields)
            case other =>
              val taken = rowsOf(other).toVector
              (taken, taken.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField]))
          (acc :+ chunk, if fields.nonEmpty then fields else partFields)
      }
    Gathered(chunks.flatten, if foundFields.nonEmpty then foundFields else schema)

  def columnsOf(rows: Vector[Row], fields: Vector[ColumnField]): Seq[Partition[Row]] =
    if rows.isEmpty then empty(fields)
    else
      val schema =
        if fields.nonEmpty then fields
        else rows.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
      if unique(schema) then Seq(Partition(toColumns(rows, schema)))
      else Seq(Partition(rows))

  def empty(fields: Vector[ColumnField]): Seq[Partition[Row]] =
    if fields.isEmpty || !unique(fields) then Seq(Partition(Vector.empty[Row]))
    else Seq(Partition(toColumns(Vector.empty, fields)))

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  def rowsOf(data: Iterable[?]): Iterator[Row] =
    data.iterator.flatMap {
      case row: Row => Some(row)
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
            case row: Row if row.fields.nonEmpty => row.fields
          }
      }

  private def pack(
      rows: Vector[Row],
      fields: Vector[ColumnField],
      rename: Boolean,
  ): WideColumns =
    val inputs = fields.zipWithIndex.map { (field, ordinal) =>
      val named = if rename then field.copy(name = s"c$ordinal") else field
      packColumn(rows, named, ordinal)
    }
    WideColumns(inputs)

  /**
   * Fill one column's typed arrays and presence bits straight from the rows, then hand them to the
   * same `nullable*` builder `WideInput.ofCells` uses, so the null placeholders, the wrong-kind
   * refusal, and the array copying match the cell path exactly. All twelve kinds go through this
   * direct fill; none falls back to `ofCells`.
   */
  private def packColumn(
      rows: Vector[Row],
      field: ColumnField,
      ordinal: Int,
  ): WideInput =
    val count = rows.size
    field.kind match
      case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
      case kind: ColumnKind.Nested =>
        WideInput.of(WideNested.ofCells(field, kind, rows.map(cellAt(_, ordinal))))
      case ColumnKind.Int32 =>
        val values = Array.ofDim[Int](count)
        val present = Array.ofDim[Boolean](count)
        var row = 0
        while (row < count) {
          cellAt(rows(row), ordinal) match
            case Cell.Int32(value) =>
              present(row) = true
              values(row) = value
            case Cell.Null => values(row) = 0
            case other => refuse(field, other)
          row += 1
        }
        WideInput.nullableInts(field.name, values, present)
      case ColumnKind.Int64 =>
        val values = Array.ofDim[Long](count)
        val present = Array.ofDim[Boolean](count)
        var row = 0
        while (row < count) {
          cellAt(rows(row), ordinal) match
            case Cell.Int64(value) =>
              present(row) = true
              values(row) = value
            case Cell.Null => values(row) = 0L
            case other => refuse(field, other)
          row += 1
        }
        WideInput.nullableLongs(field.name, values, present)
      case ColumnKind.Float64 =>
        val values = Array.ofDim[Double](count)
        val present = Array.ofDim[Boolean](count)
        var row = 0
        while (row < count) {
          cellAt(rows(row), ordinal) match
            case Cell.Float64(value) =>
              present(row) = true
              values(row) = value
            case Cell.Null => values(row) = 0.0
            case other => refuse(field, other)
          row += 1
        }
        WideInput.nullableDoubles(field.name, values, present)
      case ColumnKind.Float32 =>
        val values = Array.ofDim[Float](count)
        val present = Array.ofDim[Boolean](count)
        var row = 0
        while (row < count) {
          cellAt(rows(row), ordinal) match
            case Cell.Float32(value) =>
              present(row) = true
              values(row) = value
            case Cell.Null => values(row) = 0.0f
            case other => refuse(field, other)
          row += 1
        }
        WideInput.nullableFloats(field.name, values, present)
      case ColumnKind.Bool =>
        val values = Array.ofDim[Boolean](count)
        val present = Array.ofDim[Boolean](count)
        var row = 0
        while (row < count) {
          cellAt(rows(row), ordinal) match
            case Cell.Bool(value) =>
              present(row) = true
              values(row) = value
            case Cell.Null => values(row) = false
            case other => refuse(field, other)
          row += 1
        }
        WideInput.nullableBools(field.name, values, present)
      case ColumnKind.Utf8 =>
        val values = new Array[String](count)
        val present = Array.ofDim[Boolean](count)
        var row = 0
        while (row < count) {
          cellAt(rows(row), ordinal) match
            case Cell.Utf8(value) =>
              present(row) = true
              values(row) = value
            case Cell.Null => values(row) = ""
            case other => refuse(field, other)
          row += 1
        }
        WideInput.nullableStrings(field.name, values, present)
      case ColumnKind.Decimal(precision, _) if precision > DecimalRules.MaxPrecision =>
        WideInput.ofCells(field, Vector.tabulate(count)(row => cellAt(rows(row), ordinal)))
      case ColumnKind.Decimal(precision, scale) =>
        val values = Array.ofDim[Long](count)
        val present = Array.ofDim[Boolean](count)
        var row = 0
        while (row < count) {
          cellAt(rows(row), ordinal) match
            case Cell.Decimal(_, _, value) =>
              present(row) = true
              values(row) = value
            case Cell.Null => values(row) = 0L
            case other => refuse(field, other)
          row += 1
        }
        WideInput.nullableDecimals(field.name, precision, scale, values, present)
      case ColumnKind.Date =>
        val values = Array.ofDim[Int](count)
        val present = Array.ofDim[Boolean](count)
        var row = 0
        while (row < count) {
          cellAt(rows(row), ordinal) match
            case Cell.Date(value) =>
              present(row) = true
              values(row) = value
            case Cell.Null => values(row) = 0
            case other => refuse(field, other)
          row += 1
        }
        WideInput.nullableDates(field.name, values, present)
      case ColumnKind.Timestamp =>
        val values = Array.ofDim[Long](count)
        val present = Array.ofDim[Boolean](count)
        var row = 0
        while (row < count) {
          cellAt(rows(row), ordinal) match
            case Cell.Timestamp(value) =>
              present(row) = true
              values(row) = value
            case Cell.Null => values(row) = 0L
            case other => refuse(field, other)
          row += 1
        }
        WideInput.nullableTimestamps(field.name, values, present)
      case ColumnKind.Time =>
        val values = Array.ofDim[Long](count)
        val present = Array.ofDim[Boolean](count)
        var row = 0
        while (row < count) {
          cellAt(rows(row), ordinal) match
            case Cell.Time(value) =>
              present(row) = true
              values(row) = value
            case Cell.Null => values(row) = 0L
            case other => refuse(field, other)
          row += 1
        }
        WideInput.nullableTimes(field.name, values, present)
      case ColumnKind.Binary =>
        val values = new Array[BinaryBytes](count)
        val present = Array.ofDim[Boolean](count)
        var row = 0
        while (row < count) {
          cellAt(rows(row), ordinal) match
            case Cell.Binary(value) =>
              present(row) = true
              values(row) = value
            case Cell.Null => values(row) = BinaryBytes.empty
            case other => refuse(field, other)
          row += 1
        }
        WideInput.nullableBinaries(field.name, values, present)
      case ColumnKind.Uuid =>
        val msbs = Array.ofDim[Long](count)
        val lssbs = Array.ofDim[Long](count)
        val present = Array.ofDim[Boolean](count)
        var row = 0
        while (row < count) {
          cellAt(rows(row), ordinal) match
            case Cell.Uuid(msb, lsb) =>
              present(row) = true
              msbs(row) = msb
              lssbs(row) = lsb
            case Cell.Null =>
              msbs(row) = 0L
              lssbs(row) = 0L
            case other => refuse(field, other)
          row += 1
        }
        WideInput.nullableUuids(field.name, msbs, lssbs, present)

  private def refuse(field: ColumnField, cell: Cell): Nothing =
    throw new IllegalArgumentException(s"${field.name} is $cell, expected ${field.kind}")
