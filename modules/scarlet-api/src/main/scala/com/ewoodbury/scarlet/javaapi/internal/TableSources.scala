package com.ewoodbury.scarlet.javaapi.internal

import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong, AtomicReference}

import com.ewoodbury.scarlet.api.internal.{ColumnPlans, SchemaProjection}
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.internal.{ScarletFailure, UnsupportedColumn}
import com.ewoodbury.scarlet.core.{TableSource as CoreSource, *}
import com.ewoodbury.scarlet.javaapi.TableSource

private[javaapi] object TableSources:

  private[javaapi] def dataset(source: TableSource): Dataset[com.ewoodbury.scarlet.core.Row] =
    Dataset.fromSource(new Adapter(source))

  /** Opens the scan cursor. Tests use this to see a failure close the cursor. */
  private[javaapi] def cursor(source: TableSource): ColumnarCursor =
    new Adapter(source).scan(None, None)

  private final class Adapter(source: TableSource) extends CoreSource:

    def schema: Vector[ColumnField] = ColumnsHandles.fields(source.columns())

    @SuppressWarnings(Array("org.wartremover.warts.Null"))
    override def estimatedRows: Option[Long] =
      val boxed = source.estimatedRows()
      if boxed == null then None else Some(boxed.longValue())

    @SuppressWarnings(Array("org.wartremover.warts.Null"))
    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      val fields = schema
      val selected = projection match
        case None => fields
        case Some(names) => SchemaProjection.pick(fields, names)
      val hinted = limit match
        case None => null
        case Some(rows) =>
          if rows < 0 then throw ScarletFailure.user(s"limit $rows must not be negative")
          java.lang.Long.valueOf(rows)
      val names = if projection.isEmpty then null else selected.map(_.name).toArray
      val iterator = source.read(names, hinted)
      if iterator == null then throw ScarletFailure.user("a table scan must not be null")
      new BatchCursor(selected, iterator, limit)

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

    @scala.annotation.nowarn("id=E235")
    private def prime(): Unit =
      loaded.get() match
        case Load.Idle =>
          try loaded.set(pull())
          catch case error: Throwable => fail(error)
        case _ => ()

    @scala.annotation.nowarn("id=E235")
    @SuppressWarnings(Array("org.wartremover.warts.Equals"))
    private def fail(error: Throwable): Nothing =
      try close()
      catch
        case closing: Throwable =>
          if !(closing eq error) then error.addSuppressed(closing)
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
        if row == null then throw ScarletFailure.user("a scanned row must not be null")
        if row.length < fields.length then
          val index = produced.get() + rows.size().toLong
          throw ScarletFailure.user(
            s"row $index has ${row.length} cells, the schema has ${fields.length}",
          )
        val _ = rows.add(row)
      val _ = produced.addAndGet(rows.size().toLong)
      rows

    private def pack(rows: java.util.List[Array[Object]]): ColumnarBatch =
      val columns = fields.zipWithIndex.map { (field, ordinal) =>
        ColumnPlans.ofCells(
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
        case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
        case kind: ColumnKind.Nested => UnsupportedColumn.nested(kind)
        case ColumnKind.Int32 =>
          boxed(field, value, classOf[Integer])(number => Cell.Int32(number.intValue()))
        case ColumnKind.Int64 =>
          boxed(field, value, classOf[java.lang.Long])(number => Cell.Int64(number.longValue()))
        case ColumnKind.Float64 =>
          boxed(field, value, classOf[java.lang.Double])(number =>
            Cell.Float64(number.doubleValue()),
          )
        case ColumnKind.Float32 =>
          boxed(field, value, classOf[java.lang.Float])(number =>
            Cell.Float32(number.floatValue()),
          )
        case ColumnKind.Bool =>
          boxed(field, value, classOf[java.lang.Boolean])(flag => Cell.Bool(flag.booleanValue()))
        case ColumnKind.Utf8 =>
          boxed(field, value, classOf[String])(Cell.Utf8(_))
        case ColumnKind.Decimal(precision, scale) => decimal(field, precision, scale, value)
        case ColumnKind.Date => date(field, value)
        case ColumnKind.Timestamp => timestamp(field, value)
        case ColumnKind.Time => time(field, value)
        case ColumnKind.Binary => binary(field, value)
        case ColumnKind.Uuid =>
          boxed(field, value, classOf[java.util.UUID])(id =>
            Cell.Uuid(id.getMostSignificantBits, id.getLeastSignificantBits),
          )

  private def decimal(field: ColumnField, precision: Int, scale: Int, value: Object): Cell =
    value match
      case number: java.lang.Long => Cell.Decimal(precision, scale, number.longValue())
      case number: java.math.BigDecimal =>
        val scaled =
          try number.setScale(scale, java.math.RoundingMode.UNNECESSARY)
          catch
            case _: ArithmeticException =>
              throw ScarletFailure.user(
                s"column ${field.name} is decimal($precision, $scale)",
              )
        val unscaled =
          try scaled.longValueExact()
          catch
            case _: ArithmeticException =>
              throw ScarletFailure.user(s"column ${field.name} does not fit a long")
        Cell.Decimal(precision, scale, unscaled)
      case _ => refuse(field, value)

  private def date(field: ColumnField, value: Object): Cell =
    value match
      case number: Integer => Cell.Date(number.intValue())
      case day: java.time.LocalDate =>
        val epoch = day.toEpochDay
        if epoch < Int.MinValue.toLong || epoch > Int.MaxValue.toLong then
          throw ScarletFailure.user(s"column ${field.name} does not fit a date")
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
        throw ScarletFailure.user("a timestamp does not fit")

  /** `byte[]` erases to `Object`. The class test is the boundary before the cast. */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def binary(field: ColumnField, value: Object): Cell =
    if value.getClass == classOf[Array[Byte]] then
      Cell.Binary(BinaryBytes(value.asInstanceOf[Array[Byte]]))
    else refuse(field, value)

  private def boxed[A](field: ColumnField, value: Object, cls: Class[A])(wrap: A => Cell): Cell =
    if cls.isInstance(value) then wrap(cls.cast(value)) else refuse(field, value)

  private def refuse(field: ColumnField, value: Object): Nothing =
    throw ScarletFailure.user(
      s"column ${field.name} is ${field.kind}, found ${value.getClass.getName}",
    )
