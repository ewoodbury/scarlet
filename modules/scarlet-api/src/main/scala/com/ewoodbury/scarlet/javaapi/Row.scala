package com.ewoodbury.scarlet.javaapi

import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.{Row as CoreRow, *}

/**
 * One row of a Java-facing result: the cells in column order. [[values]] boxes each cell as its
 * Java type — `Integer` (Int32 and Date, days since 1970-01-01), `Long` (Int64, Timestamp
 * microseconds since 1970-01-01T00:00:00, Time microseconds since midnight, and Decimal unscaled),
 * `java.math.BigInteger` (the unscaled value of a Decimal result of more than 18 digits), `Double`
 * (Float64), `Float` (Float32), `Boolean` (Bool), `String` (Utf8), `byte[]` (Binary),
 * `java.util.UUID` (Uuid), a `Row` (Struct), an unmodifiable `java.util.List` (List) or
 * `java.util.Map` (Map) of such values, and `null` for a null cell.
 *
 * A row built from a columnar batch reads straight from the batch's primitive arrays and presence
 * bitmaps, so it allocates no `Cell` or row vector until a typed getter asks for one cell.
 */
final class Row private[javaapi] (private val backing: Row.Backing):

  /** The number of columns in this row. */
  def columnCount(): Int =
    backing match
      case Row.FromCore(row) => row.cells.length
      case Row.FromBatch(batch, _) => batch.columnCount

  /**
   * The cells in column order, boxed as described in the class comment. A decimal value is its
   * unscaled `Long`, or its unscaled `BigInteger` when it has more than 18 digits; [[decimal]]
   * reads both. The array is a fresh copy; modifying it does not affect this row.
   */
  // The Null suppression is the boundary itself: a null cell is Java null in an Object[].
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def values(): Array[Object] =
    backing match
      case Row.FromCore(row) =>
        val cells = row.cells
        val out = new Array[Object](cells.length)
        cells.iterator.zipWithIndex.foreach { (cell, index) =>
          out(index) = box(cell)
        }
        out
      case Row.FromBatch(batch, index) =>
        Row.valuesOf(batch, index)

  private def box(cell: Cell): Object = Row.box(cell)

  /** True when the cell at `ordinal` is null. */
  def isNull(ordinal: Int): Boolean = at(ordinal) == Cell.Null

  /**
   * The decimal at `ordinal` as a `BigDecimal`, or null when the cell is null. Throws when the
   * column is not a decimal or `ordinal` is outside the row.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def decimal(ordinal: Int): java.math.BigDecimal = at(ordinal) match
    case Cell.Null => null
    case Cell.Decimal(_, scale, value) => java.math.BigDecimal.valueOf(value, scale)
    case Cell.WideDecimal(_, scale, value) => new java.math.BigDecimal(value, scale)
    case _ => refuse(ordinal, "decimal")

  /**
   * The date at `ordinal` as a `LocalDate` (days since 1970-01-01), or null when the cell is null.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def localDate(ordinal: Int): java.time.LocalDate = at(ordinal) match
    case Cell.Null => null
    case Cell.Date(days) =>
      try java.time.LocalDate.ofEpochDay(days.toLong)
      catch
        case caught: java.time.DateTimeException =>
          throw ScarletFailure.user(s"column $ordinal does not fit a LocalDate", caught)
    case _ => refuse(ordinal, "date")

  /**
   * The timestamp at `ordinal` as a `LocalDateTime` in UTC, or null when the cell is null. The
   * stored value is microseconds since 1970-01-01T00:00:00.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def localDateTime(ordinal: Int): java.time.LocalDateTime = at(ordinal) match
    case Cell.Null => null
    case Cell.Timestamp(micros) => dateTime(ordinal, micros)
    case _ => refuse(ordinal, "timestamp")

  /** The timestamp at `ordinal` as an `Instant`, or null when the cell is null. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def instant(ordinal: Int): java.time.Instant = at(ordinal) match
    case Cell.Null => null
    case Cell.Timestamp(micros) => instantOf(ordinal, micros)
    case _ => refuse(ordinal, "timestamp")

  /**
   * The time at `ordinal` as a `LocalTime` (microseconds since midnight), or null when the cell is
   * null.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def localTime(ordinal: Int): java.time.LocalTime = at(ordinal) match
    case Cell.Null => null
    case Cell.Time(micros) =>
      try java.time.LocalTime.ofNanoOfDay(Math.multiplyExact(micros, 1000L))
      catch
        case caught: java.time.DateTimeException =>
          throw ScarletFailure.user(s"column $ordinal does not fit a LocalTime", caught)
        case caught: ArithmeticException =>
          throw ScarletFailure.user(s"column $ordinal does not fit a LocalTime", caught)
    case _ => refuse(ordinal, "time")

  /** The uuid at `ordinal`, or null when the cell is null. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def uuid(ordinal: Int): java.util.UUID = at(ordinal) match
    case Cell.Null => null
    case Cell.Uuid(msb, lsb) => new java.util.UUID(msb, lsb)
    case _ => refuse(ordinal, "uuid")

  /** A copy of the binary cell at `ordinal`, or null when the cell is null. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def bytes(ordinal: Int): Array[Byte] = at(ordinal) match
    case Cell.Null => null
    case Cell.Binary(value) => value.toArray
    case _ => refuse(ordinal, "binary")

  private def at(ordinal: Int): Cell =
    backing match
      case Row.FromCore(row) =>
        row.cells.lift(ordinal).getOrElse {
          throw ScarletFailure.user(s"column $ordinal outside width ${row.cells.length}")
        }
      case Row.FromBatch(batch, index) =>
        if ordinal < 0 || ordinal >= batch.columnCount then
          throw ScarletFailure.user(
            s"column $ordinal outside width ${batch.columnCount}",
          )
        Row.cellAt(batch, ordinal, index)

  private def refuse(ordinal: Int, expected: String): Nothing =
    throw ScarletFailure.user(s"column $ordinal is not a $expected")

  private def dateTime(ordinal: Int, micros: Long): java.time.LocalDateTime =
    val instant = instantOf(ordinal, micros)
    java.time.LocalDateTime.ofInstant(instant, java.time.ZoneOffset.UTC)

  private def instantOf(ordinal: Int, micros: Long): java.time.Instant =
    val seconds = Math.floorDiv(micros, 1000000L)
    val nanos = Math.floorMod(micros, 1000000L) * 1000L
    try java.time.Instant.ofEpochSecond(seconds, nanos)
    catch
      case caught: java.time.DateTimeException =>
        throw ScarletFailure.user(s"column $ordinal does not fit an Instant", caught)
      case caught: ArithmeticException =>
        throw ScarletFailure.user(s"column $ordinal does not fit an Instant", caught)

object Row:

  /** Where a [[Row]] reads its cells from: a materialized core row, or one batch row. */
  private[javaapi] sealed trait Backing

  private[javaapi] final case class FromCore(row: CoreRow) extends Backing

  private[javaapi] final case class FromBatch(batch: ColumnarBatch, index: Int) extends Backing

  /** A row over an already-materialized core row. */
  private[javaapi] def fromCore(row: CoreRow): Row =
    new Row(FromCore(row))

  /**
   * A row over one row of a columnar batch. Throws `IllegalArgumentException` when out of range.
   */
  private[javaapi] def fromBatch(batch: ColumnarBatch, index: Int): Row =
    if index < 0 || index >= batch.rowCount then
      throw ScarletFailure.user(s"row $index outside length ${batch.rowCount}")
    new Row(FromBatch(batch, index))

  /**
   * Builds one array of batch-backed rows across all partitions without decoding core rows or
   * boxing cells eagerly.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[javaapi] def fromBatches(batches: Vector[ColumnarBatch]): Array[Row] =
    var total = 0L
    batches.foreach(batch => total += batch.rowCount.toLong)
    if total > Int.MaxValue.toLong then
      throw ScarletFailure.user(s"result has $total rows, exceeding Java array length")
    val out = new Array[Row](total.toInt)
    var pos = 0
    batches.foreach { batch =>
      val count = batch.rowCount
      var index = 0
      while index < count do
        out(pos) = new Row(FromBatch(batch, index))
        pos += 1
        index += 1
    }
    out

  /**
   * The boxed values of one batch row, read directly from the primitive arrays and presence
   * bitmaps. Throws `IllegalArgumentException` when `index` is out of range.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Var"))
  private[javaapi] def valuesOf(batch: ColumnarBatch, index: Int): Array[Object] =
    if index < 0 || index >= batch.rowCount then
      throw ScarletFailure.user(s"row $index outside length ${batch.rowCount}")
    val out = new Array[Object](batch.columnCount)
    val fieldArray = batch.fields.toArray
    var ordinal = 0
    while ordinal < batch.columnCount do
      fieldArray(ordinal).kind match
        case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
        case _ => ()
      BatchAccess.column(batch, ordinal) match
        case found: WideInt32 =>
          if index < found.present.length && found.present(index) then
            out(ordinal) = Integer.valueOf(found.values(index))
        case found: WideInt64 =>
          if index < found.present.length && found.present(index) then
            out(ordinal) = java.lang.Long.valueOf(found.values(index))
        case found: WideInt128 =>
          if index < found.present.length && found.present(index) then
            val value = Decimal38.big(found.highs(index), found.lows(index))
            out(ordinal) =
              if Decimal38.narrow(value) then java.lang.Long.valueOf(value.longValue)
              else value
        case found: WideFloat64 =>
          if index < found.present.length && found.present(index) then
            out(ordinal) = java.lang.Double.valueOf(found.values(index))
        case found: WideFloat32 =>
          if index < found.present.length && found.present(index) then
            out(ordinal) = java.lang.Float.valueOf(found.values(index))
        case found: WideBool =>
          if index < found.present.length && found.present(index) then
            out(ordinal) = java.lang.Boolean.valueOf(found.values(index))
        case found: WideUtf8 =>
          if index < found.present.length && found.present(index) then
            out(ordinal) = found.values(index)
        case found: WideDate =>
          if index < found.present.length && found.present(index) then
            out(ordinal) = Integer.valueOf(found.values(index))
        case found: WideTimestamp =>
          if index < found.present.length && found.present(index) then
            out(ordinal) = java.lang.Long.valueOf(found.values(index))
        case found: WideTime =>
          if index < found.present.length && found.present(index) then
            out(ordinal) = java.lang.Long.valueOf(found.values(index))
        case found: WideBinary =>
          if index < found.present.length && found.present(index) then
            out(ordinal) = found.values(index).toArray
        case found: WideUuid =>
          if index < found.present.length && found.present(index) then
            out(ordinal) = new java.util.UUID(found.msbs(index), found.lssbs(index))
        case found: WideNested =>
          if index < found.present.length && found.present(index) then
            out(ordinal) = box(found.cell(index))
        case other =>
          fieldArray(ordinal).kind match
            case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
            case _ => throw wrongKind(ordinal, "a supported kind", other)
      ordinal += 1
    out

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private[javaapi] def box(cell: Cell): Object =
    cell match
      case Cell.Int32(value) => Integer.valueOf(value)
      case Cell.Int64(value) => java.lang.Long.valueOf(value)
      case Cell.Float64(value) => java.lang.Double.valueOf(value)
      case Cell.Float32(value) => java.lang.Float.valueOf(value)
      case Cell.Bool(value) => java.lang.Boolean.valueOf(value)
      case Cell.Utf8(value) => value
      case Cell.Decimal(_, _, value) => java.lang.Long.valueOf(value)
      case Cell.WideDecimal(_, _, value) => value
      case Cell.Date(days) => Integer.valueOf(days)
      case Cell.Timestamp(micros) => java.lang.Long.valueOf(micros)
      case Cell.Time(micros) => java.lang.Long.valueOf(micros)
      case Cell.Binary(value) => value.toArray
      case Cell.Uuid(msb, lsb) => java.util.UUID(msb, lsb)
      case Cell.Struct(row) => fromCore(row)
      case Cell.List(values) => listOf(values.map(box))
      case Cell.Map(entries) => mapOf(entries.map((key, value) => (box(key), box(value))))
      case Cell.Null => null

  /** Unmodifiable, and unlike `List.of` it can hold a null. */
  private def listOf(values: Vector[Object]): java.util.List[Object] =
    val out = new java.util.ArrayList[Object](values.size)
    values.foreach(out.add(_))
    java.util.Collections.unmodifiableList(out)

  /** Unmodifiable, in the order of the entries. The last entry of a repeated key stays. */
  private def mapOf(entries: Vector[(Object, Object)]): java.util.Map[Object, Object] =
    val out = new java.util.LinkedHashMap[Object, Object]()
    entries.foreach((key, value) => out.put(key, value))
    java.util.Collections.unmodifiableMap(out)

  /** One cell of a batch row, as a `Cell`. A clear presence bit is `Cell.Null`. */
  private[javaapi] def cellAt(batch: ColumnarBatch, ordinal: Int, index: Int): Cell =
    val present = rawPresence(batch, ordinal)
    if index >= present.length || !present(index) then Cell.Null
    else
      batch.fields.lift(ordinal) match
        case None =>
          throw ScarletFailure.user(
            s"column $ordinal outside width ${batch.columnCount}",
          )
        case Some(field) =>
          field.kind match
            case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
            case _: ColumnKind.Nested => BatchAccess.column(batch, ordinal).cell(index)
            case ColumnKind.Int32 => Cell.Int32(rawInts(batch, ordinal)(index))
            case ColumnKind.Int64 => Cell.Int64(rawLongs(batch, ordinal)(index))
            case ColumnKind.Float64 => Cell.Float64(rawDoubles(batch, ordinal)(index))
            case ColumnKind.Float32 => Cell.Float32(rawFloats(batch, ordinal)(index))
            case ColumnKind.Bool => Cell.Bool(rawBools(batch, ordinal)(index))
            case ColumnKind.Utf8 => Cell.Utf8(rawStrings(batch, ordinal)(index))
            case ColumnKind.Decimal(precision, scale) =>
              BatchAccess.column(batch, ordinal) match
                case wide: WideInt128 => wide.cell(index)
                case _ => Cell.Decimal(precision, scale, rawLongs(batch, ordinal)(index))
            case ColumnKind.Date => Cell.Date(rawDates(batch, ordinal)(index))
            case ColumnKind.Timestamp => Cell.Timestamp(rawTimestamps(batch, ordinal)(index))
            case ColumnKind.Time => Cell.Time(rawTimes(batch, ordinal)(index))
            case ColumnKind.Binary =>
              Cell.Binary(BinaryBytes(rawBinaries(batch, ordinal)(index).toArray))
            case ColumnKind.Uuid =>
              Cell.Uuid(rawUuidMsbs(batch, ordinal)(index), rawUuidLsbs(batch, ordinal)(index))

  private def rawPresence(batch: ColumnarBatch, ordinal: Int): Array[Boolean] =
    BatchAccess.column(batch, ordinal) match
      case found: WideInt32 => found.present
      case found: WideInt64 => found.present
      case found: WideInt128 => found.present
      case found: WideFloat64 => found.present
      case found: WideFloat32 => found.present
      case found: WideBool => found.present
      case found: WideUtf8 => found.present
      case found: WideDate => found.present
      case found: WideTimestamp => found.present
      case found: WideTime => found.present
      case found: WideBinary => found.present
      case found: WideUuid => found.present
      case found: WideNested => found.present

  private def wrongKind(ordinal: Int, kind: String, other: Any): IllegalArgumentException =
    new IllegalArgumentException(s"column $ordinal is not $kind: $other")

  private def rawInts(batch: ColumnarBatch, ordinal: Int): Array[Int] =
    BatchAccess.column(batch, ordinal) match
      case found: WideInt32 => found.values
      case other => throw wrongKind(ordinal, "Int32", other)

  private def rawLongs(batch: ColumnarBatch, ordinal: Int): Array[Long] =
    BatchAccess.column(batch, ordinal) match
      case found: WideInt64 => found.values
      case other => throw wrongKind(ordinal, "Int64", other)

  private def rawDoubles(batch: ColumnarBatch, ordinal: Int): Array[Double] =
    BatchAccess.column(batch, ordinal) match
      case found: WideFloat64 => found.values
      case other => throw wrongKind(ordinal, "Float64", other)

  private def rawFloats(batch: ColumnarBatch, ordinal: Int): Array[Float] =
    BatchAccess.column(batch, ordinal) match
      case found: WideFloat32 => found.values
      case other => throw wrongKind(ordinal, "Float32", other)

  private def rawBools(batch: ColumnarBatch, ordinal: Int): Array[Boolean] =
    BatchAccess.column(batch, ordinal) match
      case found: WideBool => found.values
      case other => throw wrongKind(ordinal, "Bool", other)

  private def rawStrings(batch: ColumnarBatch, ordinal: Int): Array[String] =
    BatchAccess.column(batch, ordinal) match
      case found: WideUtf8 => found.values
      case other => throw wrongKind(ordinal, "Utf8", other)

  private def rawDates(batch: ColumnarBatch, ordinal: Int): Array[Int] =
    BatchAccess.column(batch, ordinal) match
      case found: WideDate => found.values
      case other => throw wrongKind(ordinal, "Date", other)

  private def rawTimestamps(batch: ColumnarBatch, ordinal: Int): Array[Long] =
    BatchAccess.column(batch, ordinal) match
      case found: WideTimestamp => found.values
      case other => throw wrongKind(ordinal, "Timestamp", other)

  private def rawTimes(batch: ColumnarBatch, ordinal: Int): Array[Long] =
    BatchAccess.column(batch, ordinal) match
      case found: WideTime => found.values
      case other => throw wrongKind(ordinal, "Time", other)

  private def rawBinaries(batch: ColumnarBatch, ordinal: Int): Array[BinaryBytes] =
    BatchAccess.column(batch, ordinal) match
      case found: WideBinary => found.values
      case other => throw wrongKind(ordinal, "Binary", other)

  private def rawUuidMsbs(batch: ColumnarBatch, ordinal: Int): Array[Long] =
    BatchAccess.column(batch, ordinal) match
      case found: WideUuid => found.msbs
      case other => throw wrongKind(ordinal, "Uuid", other)

  private def rawUuidLsbs(batch: ColumnarBatch, ordinal: Int): Array[Long] =
    BatchAccess.column(batch, ordinal) match
      case found: WideUuid => found.lssbs
      case other => throw wrongKind(ordinal, "Uuid", other)
