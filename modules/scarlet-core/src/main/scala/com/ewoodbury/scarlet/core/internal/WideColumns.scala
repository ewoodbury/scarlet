package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.Check.require
import com.ewoodbury.scarlet.core.internal.{WideColumn, WideInput}

private[scarlet] final class WideColumns private (
    val fields: Vector[ColumnField],
    val length: Int,
    held: Vector[Option[WideColumn]],
) extends Iterable[Row]:

  private def this(buffers: Vector[WideColumn]) =
    this(
      buffers.map(_.field),
      buffers.headOption.map(_.length).getOrElse(0),
      buffers.map(Some(_)),
    )

  // A column that was not read gets its nulls when a reader of rows asks for them.
  private lazy val buffers: Vector[WideColumn] =
    held.lazyZip(fields).map((found, field) => found.getOrElse(nulls(field)))

  private def nulls(field: ColumnField): WideColumn = WideInput.allNull(field, length).toColumn

  /** Each column, or None for one that was not read and is null in every row. */
  private[scarlet] def read: Vector[Option[WideColumn]] = held

  override def knownSize: Int = length

  /** The columnar engine's encoded batch of this table, once built. */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
  @volatile private[scarlet] var encoded: AnyRef = null

  def iterator: Iterator[Row] =
    Iterator.tabulate(length)(row => Row(fields, buffers.map(_.cell(row))))

  private[scarlet] def columns: Vector[WideColumn] = buffers

  def rows: Vector[Row] = iterator.toVector

  /** A read-only columnar view of this table. The view shares this table's column storage. */
  def columnar: ColumnarBatch = ColumnarBatch.fromColumns(this)

  /**
   * Rows from `from` inclusive to `until` exclusive. The slice keeps this schema, including when
   * it is empty.
   */
  override def slice(from: Int, until: Int): WideColumns =
    require(
      from >= 0 && until >= from && until <= length,
      s"slice $from until $until outside length $length",
    )
    // A full-range slice shares storage: columns are never mutated after construction, and
    // `project`/`renamed` already share arrays the same way.
    if (from == 0 && until == length) then this
    else
      val count = until - from
      val indexes = Array.tabulate(count)(offset => from + offset)
      new WideColumns(buffers.map(_.copyRows(indexes, count)))

  /** `spec` is output order. Each pair is a source ordinal and the output name. */
  def project(spec: Vector[(Int, String)]): WideColumns =
    require(spec.nonEmpty, "project needs a column")
    val names = spec.map(_._2)
    require(names.forall(_.nonEmpty), "column name must not be empty")
    require(names.distinct.size == names.size, "column names must be unique")
    new WideColumns(spec.map { (ordinal, name) => at(ordinal).renamed(name) })

  private def at(ordinal: Int): WideColumn =
    buffers
      .lift(ordinal)
      .getOrElse(
        throw new IllegalArgumentException(s"column $ordinal outside width ${buffers.size}"),
      )

private[scarlet] object WideColumns:

  /** A table of `fields` where `read` has the columns by ordinal, and all others are null. */
  private[scarlet] def ofRead(
      fields: Vector[ColumnField],
      length: Int,
      read: Vector[Option[WideInput]],
  ): WideColumns =
    require(fields.nonEmpty && fields.size == read.size, "a wide row needs a field per column")
    require(fields.map(_.name).distinct.size == fields.size, "column names must be unique")
    val held = read.map(_.map(_.toColumn))
    fields.lazyZip(held).foreach { (field, found) =>
      found.foreach { column =>
        require(
          column.field == field && column.length == length,
          s"column ${column.field.name} has length ${column.length}, expected $length",
        )
      }
    }
    new WideColumns(fields, length, held)

  private[scarlet] def apply(inputs: Vector[WideInput]): WideColumns =
    require(inputs.nonEmpty, "a wide row needs at least one column")
    val buffers = inputs.map(_.toColumn)
    val width = buffers.headOption.map(_.length).getOrElse(0)
    buffers.foreach { buffer =>
      require(
        buffer.length == width,
        s"column ${buffer.field.name} has length ${buffer.length}, expected $width",
      )
    }
    val names = buffers.map(_.field.name)
    require(names.distinct.size == names.size, "column names must be unique")
    new WideColumns(buffers)

  /**
   * Like [[apply]], in ordinal order, keeping a repeated name. [[apply]], [[ofRead]], and
   * [[WideColumns.project]] still require unique names.
   */
  private[scarlet] def positional(inputs: Vector[WideInput]): WideColumns =
    require(inputs.nonEmpty, "a wide row needs at least one column")
    val buffers = inputs.map(_.toColumn)
    val width = buffers.headOption.map(_.length).getOrElse(0)
    buffers.foreach { buffer =>
      require(
        buffer.length == width,
        s"column ${buffer.field.name} has length ${buffer.length}, expected $width",
      )
    }
    new WideColumns(buffers)

private[scarlet] final class WideInt32 private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Int],
    private[scarlet] val present: Array[Boolean],
    private[scarlet] val fullyPresent: Boolean,
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Int32(values(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideInt32(field.copy(name = name), values, present, fullyPresent)

  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[Int](count)
    val bits = new Array[Boolean](count)
    val all = ColumnCopy.gather(values, present, rows, count, out, bits)
    new WideInt32(field, out, bits, all)

private[scarlet] final class WideInt64 private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Long],
    private[scarlet] val present: Array[Boolean],
    private[scarlet] val fullyPresent: Boolean,
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell =
    if (!present(row)) then Cell.Null
    else
      field.kind match
        case ColumnKind.Decimal(precision, scale) => Cell.Decimal(precision, scale, values(row))
        case _ => Cell.Int64(values(row))
  def renamed(name: String): WideColumn =
    new WideInt64(field.copy(name = name), values, present, fullyPresent)

  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[Long](count)
    val bits = new Array[Boolean](count)
    val all = ColumnCopy.gatherValues(values, present, rows, count, out, bits)
    new WideInt64(field, out, bits, all)

/**
 * A decimal column where some value has more than 18 digits: 128-bit values in two arrays, as
 * [[Decimal38]] describes. Only a result has one. A decimal column of shorter values is a
 * [[WideInt64]].
 */
private[scarlet] final class WideInt128 private[scarlet] (
    val field: ColumnField,
    private[scarlet] val highs: Array[Long],
    private[scarlet] val lows: Array[Long],
    private[scarlet] val present: Array[Boolean],
    private[scarlet] val fullyPresent: Boolean,
) extends WideColumn:
  private val (precision, scale) = field.kind match
    case ColumnKind.Decimal(foundPrecision, foundScale) => (foundPrecision, foundScale)
    case other => throw new IllegalArgumentException(s"${field.name} is $other, expected decimal")
  def length: Int = lows.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell =
    if (present(row)) then Decimal38.cell(precision, scale, highs(row), lows(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideInt128(field.copy(name = name), highs, lows, present, fullyPresent)

  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val outHighs = new Array[Long](count)
    val outLows = new Array[Long](count)
    val bits = new Array[Boolean](count)
    val _ = ColumnCopy.gatherValues(highs, present, rows, count, outHighs, bits)
    val all = ColumnCopy.gatherValues(lows, present, rows, count, outLows, bits)
    new WideInt128(field, outHighs, outLows, bits, all)

private[scarlet] final class WideFloat64 private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Double],
    private[scarlet] val present: Array[Boolean],
    private[scarlet] val fullyPresent: Boolean,
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Float64(values(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideFloat64(field.copy(name = name), values, present, fullyPresent)

  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[Double](count)
    val bits = new Array[Boolean](count)
    val all = ColumnCopy.gatherValues(values, present, rows, count, out, bits)
    new WideFloat64(field, out, bits, all)

private[scarlet] final class WideBool private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Boolean],
    private[scarlet] val present: Array[Boolean],
    private[scarlet] val fullyPresent: Boolean,
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Bool(values(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideBool(field.copy(name = name), values, present, fullyPresent)

  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[Boolean](count)
    val bits = new Array[Boolean](count)
    val all = ColumnCopy.gatherValues(values, present, rows, count, out, bits)
    new WideBool(field, out, bits, all)

/**
 * The dictionary view a decoder already had for a UTF-8 column. Every present row satisfies
 * `values(row) == dictionary(codes(row))`; an absent row's code carries no meaning. Entries may
 * repeat or go unused. Both arrays are shared and never written.
 */
private[scarlet] final class Utf8Codes(
    private[scarlet] val codes: Array[Int],
    private[scarlet] val texts: Texts,
    private[scarlet] val hashes: DictHashes,
):
  def this(codes: Array[Int], dictionary: Array[String], hashes: DictHashes) =
    this(codes, Texts.of(dictionary), hashes)

  def this(codes: Array[Int], dictionary: Array[String]) =
    this(codes, dictionary, new DictHashes(dictionary))

  /** Every entry as a string. */
  private[scarlet] def dictionary: Array[String] = texts.all

private[scarlet] object Utf8Codes:
  /**
   * Whether `rows` rows go through a dictionary of `entries` rather than through their strings. It
   * costs one array of `entries` ints, against reading each row's string.
   */
  def indexes(entries: Int, rows: Int): Boolean = entries <= math.max(1024L, rows.toLong * 16)

/**
 * A text column has a string for each row in `given`, or only the codes of `coded`, and then
 * `given` has another length. Such a column makes its strings when somebody asks for [[values]].
 *
 * `textBytes` is what the strings take that a scan made for this column, and zero for others.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[scarlet] final class WideUtf8 private[scarlet] (
    val field: ColumnField,
    given0: Array[String],
    private[scarlet] val present: Array[Boolean],
    private[scarlet] val fullyPresent: Boolean,
    private[scarlet] val coded: Option[Utf8Codes] = None,
    private[scarlet] val textBytes: Long = 0L,
) extends WideColumn:
  val length: Int = coded.fold(given0.length)(_.codes.length)

  @volatile private var made: Array[String] = if given0.length == length then given0 else null

  /** The strings that are here already. Empty when there are none. */
  private[scarlet] def held: Array[String] =
    val found = made
    if found eq null then Array.empty[String] else found

  /** The string of each row, and an empty one for a null. Nobody writes the array. */
  private[scarlet] def values: Array[String] =
    val found = made
    if found ne null then found
    else
      synchronized {
        if made eq null then made = coded.fold(given0)(strings)
        made
      }

  private def strings(view: Utf8Codes): Array[String] =
    // Rows with one code share one string, unless the dictionary is far longer than the column.
    // Columns of one dictionary share them too. This column holds them either way.
    val shared = Utf8Codes.indexes(view.texts.length, length)
    val out = new Array[String](length)
    var row = 0
    while row < length do
      out(row) =
        if !present(row) then ""
        else if shared then view.texts.shared(view.codes(row))
        else view.texts(view.codes(row))
      row += 1
    out

  /** The string of a present row, which this column does not keep when it has to be made. */
  private[scarlet] def text(row: Int): String =
    val found = made
    if found ne null then found(row)
    else coded.fold(values(row))(view => view.texts(view.codes(row)))

  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Utf8(text(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideUtf8(field.copy(name = name), held, present, fullyPresent, coded, textBytes)

  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val source = made
    val bits = new Array[Boolean](count)
    val (out, all) =
      if source eq null then
        (Array.empty[String], ColumnCopy.gatherFlags(present, rows, count, bits))
      else
        val copied = new Array[String](count)
        (copied, ColumnCopy.gatherOr(source, present, rows, count, copied, bits, ""))
    val kept = coded match
      case Some(view) =>
        val codes = new Array[Int](count)
        ColumnCopy.gatherCodes(view.codes, rows, count, codes)
        Some(new Utf8Codes(codes, view.texts, view.hashes))
      case None => None
    val text = if length == 0 then 0L else (textBytes.toDouble / length * count).toLong
    new WideUtf8(field, out, bits, all, kept, text)

private[scarlet] final class WideFloat32 private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Float],
    private[scarlet] val present: Array[Boolean],
    private[scarlet] val fullyPresent: Boolean,
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Float32(values(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideFloat32(field.copy(name = name), values, present, fullyPresent)

  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[Float](count)
    val bits = new Array[Boolean](count)
    val all = ColumnCopy.gatherValues(values, present, rows, count, out, bits)
    new WideFloat32(field, out, bits, all)

/** Days since 1970-01-01. A clear presence bit stores `0` and is null. */
private[scarlet] final class WideDate private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Int],
    private[scarlet] val present: Array[Boolean],
    private[scarlet] val fullyPresent: Boolean,
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Date(values(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideDate(field.copy(name = name), values, present, fullyPresent)

  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[Int](count)
    val bits = new Array[Boolean](count)
    val all = ColumnCopy.gatherValues(values, present, rows, count, out, bits)
    new WideDate(field, out, bits, all)

/**
 * Microseconds since 1970-01-01T00:00:00, with no zone. A clear presence bit stores `0` and is
 * null.
 */
private[scarlet] final class WideTimestamp private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Long],
    private[scarlet] val present: Array[Boolean],
    private[scarlet] val fullyPresent: Boolean,
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell =
    if (present(row)) then Cell.Timestamp(values(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideTimestamp(field.copy(name = name), values, present, fullyPresent)

  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[Long](count)
    val bits = new Array[Boolean](count)
    val all = ColumnCopy.gatherValues(values, present, rows, count, out, bits)
    new WideTimestamp(field, out, bits, all)

/**
 * Microseconds since midnight, 00:00:00 through 23:59:59.999999. A clear bit stores `0` and is
 * null.
 */
private[scarlet] final class WideTime private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Long],
    private[scarlet] val present: Array[Boolean],
    private[scarlet] val fullyPresent: Boolean,
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Time(values(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideTime(field.copy(name = name), values, present, fullyPresent)

  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[Long](count)
    val bits = new Array[Boolean](count)
    val all = ColumnCopy.gatherValues(values, present, rows, count, out, bits)
    new WideTime(field, out, bits, all)

/**
 * An immutable run of bytes per row. A clear presence bit is null; the stored value of a null row
 * is the empty value and never read.
 */
private[scarlet] final class WideBinary private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[BinaryBytes],
    private[scarlet] val present: Array[Boolean],
    private[scarlet] val fullyPresent: Boolean,
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Binary(values(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideBinary(field.copy(name = name), values, present, fullyPresent)

  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[BinaryBytes](count)
    val bits = new Array[Boolean](count)
    val all = ColumnCopy.gatherOr(values, present, rows, count, out, bits, BinaryBytes.empty)
    new WideBinary(field, out, bits, all)

/**
 * The two longs of a UUID per row. A clear presence bit is null and stores `0`.
 */
private[scarlet] final class WideUuid private[scarlet] (
    val field: ColumnField,
    private[scarlet] val msbs: Array[Long],
    private[scarlet] val lssbs: Array[Long],
    private[scarlet] val present: Array[Boolean],
    private[scarlet] val fullyPresent: Boolean,
) extends WideColumn:
  def length: Int = msbs.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell =
    if (present(row)) then Cell.Uuid(msbs(row), lssbs(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideUuid(field.copy(name = name), msbs, lssbs, present, fullyPresent)

  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val outMsb = new Array[Long](count)
    val outLsb = new Array[Long](count)
    val bits = new Array[Boolean](count)
    val all = ColumnCopy.gatherUuid(msbs, lssbs, present, rows, count, outMsb, outLsb, bits)
    new WideUuid(field, outMsb, outLsb, bits, all)

/**
 * A struct, list or map per row. `children` has one column for each field of a struct, the
 * elements of a list, or the keys and the values of a map. Row `r` of a list or map has the slots
 * from `offsets(r)` until `offsets(r + 1)`. A struct has no offsets.
 */
private[scarlet] final class WideNested private[scarlet] (
    val field: ColumnField,
    private[scarlet] val kind: ColumnKind.Nested,
    private[scarlet] val offsets: Array[Int],
    private[scarlet] val children: Vector[WideColumn],
    private[scarlet] val present: Array[Boolean],
    private[scarlet] val fullyPresent: Boolean,
) extends WideColumn:
  def length: Int = present.length
  def isPresent(row: Int): Boolean = present(row)

  def cell(row: Int): Cell =
    if !present(row) then Cell.Null
    else
      kind match
        case ColumnKind.Struct(fields) => Cell.Struct(Row(fields, children.map(_.cell(row))))
        case ColumnKind.List(_) => Cell.List(children.flatMap(values(_, row)))
        case ColumnKind.Map(_, _) =>
          val pairs = children.map(values(_, row))
          Cell.Map(pairs.headOption.toVector.flatten.zip(pairs.lastOption.toVector.flatten))

  private def values(child: WideColumn, row: Int): Vector[Cell] =
    Vector.range(offsets(row), offsets(row + 1)).map(child.cell)

  def renamed(name: String): WideColumn =
    new WideNested(field.copy(name = name), kind, offsets, children, present, fullyPresent)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val bits = Array.tabulate(count)(slot => present(rows(slot)))
    val all = !bits.contains(false)
    kind match
      case ColumnKind.Struct(_) =>
        new WideNested(field, kind, offsets, children.map(_.copyRows(rows, count)), bits, all)
      case _ =>
        val out = new Array[Int](count + 1)
        var slot = 0
        while slot < count do
          val size = offsets(rows(slot) + 1) - offsets(rows(slot))
          out(slot + 1) = Math.addExact(out(slot), size)
          slot += 1
        val elements = new Array[Int](out(count))
        slot = 0
        while slot < count do
          val shift = offsets(rows(slot)) - out(slot)
          var at = out(slot)
          while at < out(slot + 1) do
            elements(at) = at + shift
            at += 1
          slot += 1
        val copied = children.map(_.copyRows(elements, elements.length))
        new WideNested(field, kind, out, copied, bits, all)

private[scarlet] object WideNested:

  /** The column of `cells`. A null cell is absent, and a cell of another kind is refused. */
  def ofCells(field: ColumnField, kind: ColumnKind.Nested, cells: Vector[Cell]): WideNested =
    def refuse(cell: Cell): Nothing =
      throw ScarletFailure.user(s"${field.name} is $cell, expected ${kind.label}")
    def child(name: String, of: ColumnKind, values: Vector[Cell]): WideColumn =
      WideInputCells.ofCells(ColumnField(name, of), values).toColumn
    def offsets(sizes: Vector[Int]): Array[Int] = sizes.scanLeft(0)(Math.addExact).toArray
    val present = cells.map(_ != Cell.Null).toArray
    val all = !present.contains(false)
    kind match
      case ColumnKind.Struct(fields) =>
        val rows = cells.map {
          case Cell.Struct(row) if row.cells.sizeCompare(fields) == 0 => row.cells
          case Cell.Null => Vector.fill(fields.size)(Cell.Null)
          case other => refuse(other)
        }
        val children = fields.zipWithIndex.map((found, place) =>
          child(found.name, found.kind, rows.flatMap(_.lift(place))),
        )
        new WideNested(field, kind, Array.emptyIntArray, children, present, all)
      case ColumnKind.List(element) =>
        val rows = cells.map {
          case Cell.List(values) => values
          case Cell.Null => Vector.empty[Cell]
          case other => refuse(other)
        }
        val children = Vector(child("element", element, rows.flatten))
        new WideNested(field, kind, offsets(rows.map(_.size)), children, present, all)
      case ColumnKind.Map(key, value) =>
        val rows = cells.map {
          case Cell.Map(entries) => entries
          case Cell.Null => Vector.empty[(Cell, Cell)]
          case other => refuse(other)
        }
        val entries = rows.flatten
        val children =
          Vector(child("key", key, entries.map(_._1)), child("value", value, entries.map(_._2)))
        new WideNested(field, kind, offsets(rows.map(_.size)), children, present, all)

/**
 * One index walk for every [[WideColumn]] row copy.
 *
 * An absent primitive slot stays at the array's zero value. String and binary slots are written on
 * every row, so a null placeholder never remains. The cursor is the loop index.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private object ColumnCopy:

  /** Copies selected rows. Returns whether every selected row is present. */
  inline def gather[A](
      values: Array[A],
      present: Array[Boolean],
      rows: Array[Int],
      count: Int,
      out: Array[A],
      bits: Array[Boolean],
  ): Boolean =
    var index = 0
    var all = true
    while (index < count) {
      val row = rows(index)
      val bit = present(row)
      bits(index) = bit
      if (bit) then out(index) = values(row)
      else all = false
      index += 1
    }
    all

  /** Same copy as `gather`; returns whether every selected row is present. */
  inline def gatherValues[A](
      values: Array[A],
      present: Array[Boolean],
      rows: Array[Int],
      count: Int,
      out: Array[A],
      bits: Array[Boolean],
  ): Boolean =
    gather(values, present, rows, count, out, bits)

  /** One code per selected row. An absent row's code is copied and carries no meaning. */
  inline def gatherCodes(
      codes: Array[Int],
      rows: Array[Int],
      count: Int,
      out: Array[Int],
  ): Unit =
    var index = 0
    while (index < count) {
      out(index) = codes(rows(index))
      index += 1
    }

  /** Whether every row is present. */
  def gatherFlags(
      present: Array[Boolean],
      rows: Array[Int],
      count: Int,
      bits: Array[Boolean],
  ): Boolean =
    var index = 0
    var all = true
    while (index < count) {
      val bit = present(rows(index))
      bits(index) = bit
      all &= bit
      index += 1
    }
    all

  /** Writes `empty` for an absent row. Reference columns use this so the slot is never null. */
  inline def gatherOr[A](
      values: Array[A],
      present: Array[Boolean],
      rows: Array[Int],
      count: Int,
      out: Array[A],
      bits: Array[Boolean],
      empty: A,
  ): Boolean =
    var index = 0
    var all = true
    while (index < count) {
      val row = rows(index)
      val bit = present(row)
      bits(index) = bit
      out(index) = if (bit) then values(row) else empty
      if !bit then all = false
      index += 1
    }
    all

  inline def gatherUuid(
      msbs: Array[Long],
      lssbs: Array[Long],
      present: Array[Boolean],
      rows: Array[Int],
      count: Int,
      outMsb: Array[Long],
      outLsb: Array[Long],
      bits: Array[Boolean],
  ): Boolean =
    var index = 0
    var all = true
    while (index < count) {
      val row = rows(index)
      val bit = present(row)
      bits(index) = bit
      if (bit) then
        outMsb(index) = msbs(row)
        outLsb(index) = lssbs(row)
      else all = false
      index += 1
    }
    all
