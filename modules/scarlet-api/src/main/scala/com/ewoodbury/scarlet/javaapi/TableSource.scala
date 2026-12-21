package com.ewoodbury.scarlet.javaapi

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{TableSource as CoreSource, *}

/**
 * A lazy table a Java host can scan without first materializing every row.
 *
 * Subclass it, name the columns with [[columns]], and return boxed rows from [[read]]. Register
 * the subclass with [[Table.from]]. A scan runs when an action runs. `projection` is null when
 * every column is read, and otherwise the names in the order to return. `limit` is null when there
 * is no hint; a source may ignore it. Each row is one `Object[]` of cells in that column order,
 * and a null cell is Java null. The engine closes the scan.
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

    def schema: Vector[ColumnField] = source.columns().fields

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
      cursor(selected, take(iterator, limit))

  private def pick(fields: Vector[ColumnField], names: Seq[String]): Vector[ColumnField] =
    val listed = names.toVector
    require(listed.nonEmpty, "projection must name a column")
    require(listed.distinct.size == listed.size, "projection names must be unique")
    listed.map { name =>
      fields
        .find(_.name == name)
        .getOrElse(throw new IllegalArgumentException(s"column $name is not in the table"))
    }

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def take(
      iterator: java.util.Iterator[Array[Object]],
      limit: Option[Long],
  ): java.util.List[Array[Object]] =
    val rows = new java.util.ArrayList[Array[Object]]
    val cap = limit match
      case Some(rows) => rows
      case None => Long.MaxValue
    while iterator.hasNext && rows.size().toLong < cap do
      val row = iterator.next()
      if row == null then throw new IllegalArgumentException("a scanned row must not be null")
      val _ = rows.add(row)
    rows

  private def cursor(
      fields: Vector[ColumnField],
      rows: java.util.List[Array[Object]],
  ): ColumnarCursor =
    if rows.isEmpty then ColumnarCursor.of(Vector.empty)
    else
      val columns = fields.zipWithIndex.map { (field, ordinal) =>
        rowsMatch(field, rows, ordinal)
        Column.ofCells(
          field,
          Vector.tabulate(rows.size())(row => cell(field, rows.get(row)(ordinal))),
        )
      }
      ColumnarCursor.of(Vector(Column.batch(columns)))

  private def rowsMatch(
      field: ColumnField,
      rows: java.util.List[Array[Object]],
      ordinal: Int,
  ): Unit =
    def check(index: Int): Unit =
      if index < rows.size() then
        val row = rows.get(index)
        if ordinal >= row.length then
          throw new IllegalArgumentException(
            s"row $index has ${row.length} cells, the schema has ${field.name} at $ordinal",
          )
        check(index + 1)
    check(0)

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
