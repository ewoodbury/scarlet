package com.ewoodbury.scarlet.javaapi

import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong, AtomicReference}

import scala.util.control.NonFatal

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{TableSource as CoreSource, *}

/**
 * A lazy table a Java host can scan without first materializing every row.
 *
 * Subclass it, name the columns with [[columns]], and return boxed rows from [[read]]. Register
 * the subclass with [[Table.from]]. A scan runs when an action runs. `projection` is null when
 * every column is read, and otherwise the names in the order to return. `limit` is null when there
 * is no hint; a source may ignore it. The adapter still stops after that many rows, and it pulls
 * the next batch only when the engine asks. Each row is one `Object[]` of cells in that column
 * order, and a null cell is Java null. The engine closes the scan. An `AutoCloseable` iterator is
 * closed with the cursor, including when the scan stops early or fails.
 */
abstract class TableSource:

  /** Column names and kinds, in ordinal order. */
  def columns(): Columns

  /** Row estimate the planner may use. Null when the source does not know. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def estimatedRows(): java.lang.Long = null

  /**
   * The rows of one scan. `projection` null asks for [[columns]] in order. `limit` null asks for
   * every row.
   */
  def read(projection: Array[String], limit: java.lang.Long): java.util.Iterator[Array[Object]]

private[javaapi] object TableSources:

  def dataset(source: TableSource): Dataset[com.ewoodbury.scarlet.core.Row] =
    Dataset.fromSource(new Adapter(source))

  private final class Adapter(source: TableSource) extends CoreSource:

    def schema: Vector[ColumnField] = Columns.Access.fields(source.columns())

    @SuppressWarnings(Array("org.wartremover.warts.Null"))
    override def estimatedRows: Option[Long] =
      val boxed = source.estimatedRows()
      if boxed == null then None else Some(boxed.longValue())

    @SuppressWarnings(Array("org.wartremover.warts.Null"))
    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      val fields = schema
      val selected = projection match
        case None => fields
        case Some(names) => pick(fields, names)
      val hinted = limit match
        case None => null
        case Some(rows) =>
          if rows < 0 then throw new IllegalArgumentException(s"limit $rows must not be negative")
          java.lang.Long.valueOf(rows)
      val names = if projection.isEmpty then null else selected.map(_.name).toArray
      val iterator = source.read(names, hinted)
      if iterator == null then throw new IllegalArgumentException("a table scan must not be null")
      new BatchCursor(selected, iterator, limit)

  private def pick(fields: Vector[ColumnField], names: Seq[String]): Vector[ColumnField] =
    val listed = names.toVector
    require(listed.nonEmpty, "projection must name a column")
    require(listed.distinct.size == listed.size, "projection names must be unique")
    listed.map { name =>
      fields
        .find(_.name == name)
        .getOrElse(throw new IllegalArgumentException(s"column $name is not in the table"))
    }

  /** Rows pulled into one columnar batch before the engine asks for the next. */
  private val BatchRows: Int = 4096

  /**
   * Pulls [[BatchRows]] rows at a time, stops at `limit`, and closes an `AutoCloseable` iterator
   * when the cursor closes, the limit is reached, the iterator is exhausted, or a pull fails.
   */
  private final class BatchCursor(
      fields: Vector[ColumnField],
      iterator: java.util.Iterator[Array[Object]],
      limit: Option[Long],
  ) extends ColumnarCursor:

    private val open = new AtomicBoolean(true)
    private val drained = new AtomicBoolean(false)
    private val iteratorClosed = new AtomicBoolean(false)
    private val produced = new AtomicLong(0L)
    private val loaded = new AtomicReference[Load](Load.Idle)

    private enum Load:
      case Idle
      case Ready(batch: ColumnarBatch)
      case Finished

    def hasNext: Boolean =
      if !open.get() then false
      else
        prime()
        loaded.get() match
          case Load.Ready(_) => true
          case _ => false

    def next(): ColumnarBatch =
      if !open.get() then throw new NoSuchElementException("columnar cursor is closed")
      if !hasNext then throw new NoSuchElementException("columnar cursor is exhausted")
      loaded.get() match
        case Load.Ready(batch) =>
          loaded.set(Load.Idle)
          if drained.get() then close()
          batch
        case _ => throw new NoSuchElementException("columnar cursor is exhausted")

    def close(): Unit =
      if open.compareAndSet(true, false) then
        loaded.set(Load.Finished)
        closeIterator()

    private def prime(): Unit =
      loaded.get() match
        case Load.Idle =>
          try loaded.set(pull())
          catch case NonFatal(error) => fail(error)
        case _ => ()

    private def fail(error: Throwable): Nothing =
      try close()
      catch case NonFatal(closing) => error.addSuppressed(closing)
      throw error

    private def pull(): Load =
      if drained.get() then
        closeIterator()
        Load.Finished
      else
        val cap = room()
        if cap == 0 || !iterator.hasNext then finish()
        else
          val rows = fill(cap)
          if rows.isEmpty then finish()
          else
            val batch = pack(rows)
            if room() == 0 || !iterator.hasNext then drained.set(true)
            if drained.get() then closeIterator()
            Load.Ready(batch)

    private def finish(): Load =
      drained.set(true)
      closeIterator()
      Load.Finished

    private def room(): Int =
      val left = limit.fold(Long.MaxValue)(cap => cap - produced.get())
      if left <= 0L then 0 else math.min(BatchRows.toLong, left).toInt

    @SuppressWarnings(Array("org.wartremover.warts.Null"))
    private def fill(cap: Int): java.util.List[Array[Object]] =
      val rows = new java.util.ArrayList[Array[Object]]
      while iterator.hasNext && rows.size() < cap do
        val row = iterator.next()
        if row == null then throw new IllegalArgumentException("a scanned row must not be null")
        if row.length < fields.length then
          val index = produced.get() + rows.size().toLong
          throw new IllegalArgumentException(
            s"row $index has ${row.length} cells, the schema has ${fields.length}",
          )
        val _ = rows.add(row)
      val _ = produced.addAndGet(rows.size().toLong)
      rows

    private def pack(rows: java.util.List[Array[Object]]): ColumnarBatch =
      val columns = fields.zipWithIndex.map { (field, ordinal) =>
        Column.ofCells(
          field,
          Vector.tabulate(rows.size())(index => cell(field, rows.get(index)(ordinal))),
        )
      }
      Column.batch(columns)

    private def closeIterator(): Unit =
      if iteratorClosed.compareAndSet(false, true) then
        iterator match
          case closeable: AutoCloseable => closeable.close()
          case _ => ()

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def cell(field: ColumnField, value: Object): Cell =
    if value == null then Cell.Null
    else
      field.kind match
        case ColumnKind.Int32 =>
          value match
            case number: Integer => Cell.Int32(number.intValue())
            case _ => refuse(field, value)
        case ColumnKind.Int64 =>
          value match
            case number: java.lang.Long => Cell.Int64(number.longValue())
            case _ => refuse(field, value)
        case ColumnKind.Float64 =>
          value match
            case number: java.lang.Double => Cell.Float64(number.doubleValue())
            case _ => refuse(field, value)
        case ColumnKind.Float32 =>
          value match
            case number: java.lang.Float => Cell.Float32(number.floatValue())
            case _ => refuse(field, value)
        case ColumnKind.Bool =>
          value match
            case flag: java.lang.Boolean => Cell.Bool(flag.booleanValue())
            case _ => refuse(field, value)
        case ColumnKind.Utf8 =>
          value match
            case text: String => Cell.Utf8(text)
            case _ => refuse(field, value)
        case ColumnKind.Decimal(precision, scale) => decimal(field, precision, scale, value)
        case ColumnKind.Date => date(field, value)
        case ColumnKind.Timestamp => timestamp(field, value)
        case ColumnKind.Time => time(field, value)
        case ColumnKind.Binary => binary(field, value)
        case ColumnKind.Uuid =>
          value match
            case id: java.util.UUID =>
              Cell.Uuid(id.getMostSignificantBits, id.getLeastSignificantBits)
            case _ => refuse(field, value)

  private def decimal(field: ColumnField, precision: Int, scale: Int, value: Object): Cell =
    value match
      case number: java.lang.Long => Cell.Decimal(precision, scale, number.longValue())
      case number: java.math.BigDecimal =>
        val scaled =
          try number.setScale(scale, java.math.RoundingMode.UNNECESSARY)
          catch
            case _: ArithmeticException =>
              throw new IllegalArgumentException(
                s"column ${field.name} is decimal($precision, $scale)",
              )
        val unscaled =
          try scaled.longValueExact()
          catch
            case _: ArithmeticException =>
              throw new IllegalArgumentException(s"column ${field.name} does not fit a long")
        Cell.Decimal(precision, scale, unscaled)
      case _ => refuse(field, value)

  private def date(field: ColumnField, value: Object): Cell =
    value match
      case number: Integer => Cell.Date(number.intValue())
      case day: java.time.LocalDate =>
        val epoch = day.toEpochDay
        if epoch < Int.MinValue.toLong || epoch > Int.MaxValue.toLong then
          throw new IllegalArgumentException(s"column ${field.name} does not fit a date")
        Cell.Date(epoch.toInt)
      case _ => refuse(field, value)

  private def timestamp(field: ColumnField, value: Object): Cell =
    value match
      case number: java.lang.Long => Cell.Timestamp(number.longValue())
      case moment: java.time.Instant =>
        Cell.Timestamp(micros(moment.getEpochSecond, moment.getNano))
      case moment: java.time.LocalDateTime =>
        val instant = moment.toInstant(java.time.ZoneOffset.UTC)
        Cell.Timestamp(micros(instant.getEpochSecond, instant.getNano))
      case _ => refuse(field, value)

  private def time(field: ColumnField, value: Object): Cell =
    value match
      case number: java.lang.Long => Cell.Time(number.longValue())
      case clock: java.time.LocalTime => Cell.Time(clock.toNanoOfDay / 1000L)
      case _ => refuse(field, value)

  private def micros(seconds: Long, nanos: Int): Long =
    try Math.addExact(Math.multiplyExact(seconds, 1000000L), nanos / 1000L)
    catch
      case _: ArithmeticException =>
        throw new IllegalArgumentException("a timestamp does not fit")

  /** `byte[]` erases to `Object`. The class test is the boundary before the cast. */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def binary(field: ColumnField, value: Object): Cell =
    if value.getClass == classOf[Array[Byte]] then
      Cell.Binary(BinaryBytes(value.asInstanceOf[Array[Byte]]))
    else refuse(field, value)

  private def refuse(field: ColumnField, value: Object): Nothing =
    throw new IllegalArgumentException(
      s"column ${field.name} is ${field.kind}, found ${value.getClass.getName}",
    )
