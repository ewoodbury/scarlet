package com.ewoodbury.scarlet.io

import java.sql.{ResultSet, ResultSetMetaData, SQLException, Types}
import java.time.*
import java.util.{Calendar, Locale, TimeZone, UUID}

import com.ewoodbury.scarlet.core.*

/**
 * JDBC `ResultSet` adapter: a lazy [[com.ewoodbury.scarlet.core.TableSource]] over an open result
 * set, with no dependency beyond `java.sql`.
 *
 * `source` takes ownership of the `ResultSet`. It closes the result set when the scan finishes,
 * when the cursor is closed early, and when metadata validation or a row read fails. The
 * `ResultSet` is forward-only, so a source can be scanned once; a second scan is refused with a
 * user failure. `chunkRows` bounds the rows pulled into one batch; projection is honored by
 * reading only the projected columns, and `limit` stops pulling after that many rows.
 *
 * The schema is derived from `ResultSetMetaData`: BOOLEAN/BIT -> Bool; TINYINT/SMALLINT/INTEGER ->
 * Int32; BIGINT -> Int64; REAL/FLOAT -> Float32; DOUBLE -> Float64; VARCHAR/CHAR/LONGVARCHAR and
 * their N variants -> Utf8; DECIMAL/NUMERIC -> Decimal(precision, scale); DATE -> Date; TIME ->
 * Time; TIMESTAMP and TIMESTAMP_WITH_TIMEZONE -> Timestamp (UTC microseconds); BINARY/VARBINARY/
 * LONGVARBINARY -> Binary; and OTHER -> Uuid when `getObject` yields a `java.util.UUID` (or the
 * column type name is UUID, including canonical text). DATE and TIME prefer the JDBC 4.2
 * `LocalDate`/`LocalTime` object views and otherwise interpret `java.sql.Date`/`Time` in UTC;
 * TIMESTAMP prefers `LocalDateTime` and otherwise converts a `java.sql.Timestamp` through its
 * instant, so no temporal value shifts by the JVM default timezone. SQL NULL is an absent cell.
 * Unmapped SQL types, including decimals outside precision 1..18, are refused with
 * [[com.ewoodbury.scarlet.core.ScarletFailure.unsupported]] naming the column and SQL type.
 */
object Jdbc:

  /**
   * A lazy table source over `resultSet`, pulling at most `chunkRows` rows per batch. Takes
   * ownership of `resultSet`; see the class comment for its close and type-mapping contract.
   */
  def source(resultSet: ResultSet, chunkRows: Int = 4096): TableSource =
    val rs = Option(resultSet).getOrElse {
      throw ScarletFailure.user("a JDBC result set must not be null")
    }
    try
      require(chunkRows >= 1, s"chunkRows $chunkRows must be positive")
      val meta = Option(rs.getMetaData).getOrElse {
        throw ScarletFailure.user("a JDBC result set has no metadata")
      }
      val plan = JdbcPlan.of(meta)
      new JdbcResultSetSource(rs, plan.schema, plan.columns, chunkRows)
    catch
      case error =>
        closeAfterFailure(rs, error)
        throw error

  private def closeAfterFailure(resultSet: ResultSet, error: Throwable): Unit =
    try resultSet.close()
    catch case closing => error.addSuppressed(closing)

private[io] final case class JdbcColumn(
    field: ColumnField,
    ordinal: Int,
    sqlType: Int,
    typeName: String,
):
  def label: String =
    if typeName.nonEmpty then s"$typeName (JDBC $sqlType)" else s"JDBC $sqlType"

private[io] final case class JdbcPlan(schema: Vector[ColumnField], columns: Vector[JdbcColumn])

private[io] final case class JdbcPrepared(
    builders: Vector[ColumnBuilder],
    readers: Vector[ResultSet => Unit],
)

private[io] object JdbcPlan:

  def of(meta: ResultSetMetaData): JdbcPlan =
    val width = meta.getColumnCount
    if width <= 0 then throw ScarletFailure.user("a JDBC result set has no columns")
    val columns = (1 to width).map(ordinal => columnOf(meta, ordinal)).toVector
    val names = columns.map(_.field.name)
    if names.distinct.size != names.size then
      val duplicate = names.find(name => names.count(_ == name) > 1).getOrElse("")
      throw ScarletFailure.user(s"JDBC result set has duplicate column name '$duplicate'")
    JdbcPlan(columns.map(_.field), columns)

  def prepare(columns: Vector[JdbcColumn]): JdbcPrepared =
    val paired = columns.map(JdbcReaders.forColumn)
    JdbcPrepared(paired.map(_._1), paired.map(_._2))

  private def columnOf(meta: ResultSetMetaData, ordinal: Int): JdbcColumn =
    val label = Option(meta.getColumnLabel(ordinal)).filter(_.nonEmpty)
    val name = label.orElse(Option(meta.getColumnName(ordinal)).filter(_.nonEmpty)).getOrElse {
      throw ScarletFailure.user(s"JDBC column $ordinal has no name")
    }
    val sqlType = meta.getColumnType(ordinal)
    val typeName = Option(meta.getColumnTypeName(ordinal)).map(_.trim).getOrElse("")
    val kind = kindOf(meta, ordinal, name, sqlType, typeName)
    JdbcColumn(ColumnField(name, kind), ordinal, sqlType, typeName)

  private def kindOf(
      meta: ResultSetMetaData,
      ordinal: Int,
      name: String,
      sqlType: Int,
      typeName: String,
  ): ColumnKind =
    if typeName.equalsIgnoreCase("UUID") then ColumnKind.Uuid
    else
      sqlType match
        case Types.BOOLEAN | Types.BIT => ColumnKind.Bool
        case Types.TINYINT | Types.SMALLINT | Types.INTEGER => ColumnKind.Int32
        case Types.BIGINT => ColumnKind.Int64
        case Types.REAL | Types.FLOAT => ColumnKind.Float32
        case Types.DOUBLE => ColumnKind.Float64
        case Types.VARCHAR | Types.CHAR | Types.LONGVARCHAR | Types.NVARCHAR | Types.NCHAR |
            Types.LONGNVARCHAR =>
          ColumnKind.Utf8
        case Types.DECIMAL | Types.NUMERIC => decimalKind(meta, ordinal, name, sqlType, typeName)
        case Types.DATE => ColumnKind.Date
        case Types.TIME => ColumnKind.Time
        case Types.TIMESTAMP | Types.TIMESTAMP_WITH_TIMEZONE => ColumnKind.Timestamp
        case Types.BINARY | Types.VARBINARY | Types.LONGVARBINARY => ColumnKind.Binary
        case Types.OTHER => ColumnKind.Uuid
        case other => throw unsupported(name, other, typeName)

  private def decimalKind(
      meta: ResultSetMetaData,
      ordinal: Int,
      name: String,
      sqlType: Int,
      typeName: String,
  ): ColumnKind =
    val precision = meta.getPrecision(ordinal)
    val scale = meta.getScale(ordinal)
    if precision >= 1 && precision <= DecimalRules.MaxPrecision && scale >= 0 && scale <= precision
    then ColumnKind.Decimal(precision, scale)
    else
      throw ScarletFailure.unsupported(
        s"column $name has SQL type ${labelOf(sqlType, typeName)} with precision $precision and " +
          s"scale $scale; Scarlet decimals support precision 1..${DecimalRules.MaxPrecision} and " +
          "scale 0..precision",
      )

  private def unsupported(name: String, sqlType: Int, typeName: String): Nothing =
    throw ScarletFailure.unsupported(
      s"column $name has unsupported SQL type ${labelOf(sqlType, typeName)}",
    )

  private def labelOf(sqlType: Int, typeName: String): String =
    if typeName.nonEmpty then s"$typeName (JDBC $sqlType)" else s"JDBC $sqlType"

private[io] object JdbcReaders:

  def forColumn(column: JdbcColumn): (ColumnBuilder, ResultSet => Unit) =
    val field = column.field
    field.kind match
      case ColumnKind.Int32 =>
        val builder = new Int32Builder(field)
        (builder, rs => read(rs, column.ordinal)(rs.getInt)(builder.add, builder.addAbsent()))
      case ColumnKind.Int64 =>
        val builder = new Int64Builder(field)
        (builder, rs => read(rs, column.ordinal)(rs.getLong)(builder.add, builder.addAbsent()))
      case ColumnKind.Float64 =>
        val builder = new Float64Builder(field)
        (builder, rs => read(rs, column.ordinal)(rs.getDouble)(builder.add, builder.addAbsent()))
      case ColumnKind.Float32 =>
        val builder = new Float32Builder(field)
        (builder, rs => read(rs, column.ordinal)(rs.getFloat)(builder.add, builder.addAbsent()))
      case ColumnKind.Bool =>
        val builder = new BoolBuilder(field)
        (builder, rs => read(rs, column.ordinal)(rs.getBoolean)(builder.add, builder.addAbsent()))
      case ColumnKind.Utf8 =>
        val builder = new Utf8Builder(field)
        (builder, rs => read(rs, column.ordinal)(rs.getString)(builder.add, builder.addAbsent()))
      case ColumnKind.Decimal(precision, scale) =>
        val builder = new DecimalBuilder(field, precision, scale)
        (
          builder,
          rs =>
            read(rs, column.ordinal)(rs.getBigDecimal)(
              value => builder.add(decimalUnscaled(value, field, precision, scale)),
              builder.addAbsent(),
            ),
        )
      case ColumnKind.Date =>
        val builder = new DateBuilder(field)
        (
          builder,
          rs =>
            tryObject(rs, column.ordinal, classOf[LocalDate]) match
              case Some(Some(value)) => builder.add(checkedDay(value.toEpochDay, column))
              case Some(None) => builder.addAbsent()
              case None =>
                val value =
                  try rs.getDate(column.ordinal, utcCalendar())
                  catch
                    case _: SQLException | _: UnsupportedOperationException =>
                      rs.getDate(column.ordinal)
                if rs.wasNull then builder.addAbsent()
                else
                  Option(value) match
                    case Some(date) => builder.add(dateDays(date, column))
                    case None => builder.addAbsent(),
        )
      case ColumnKind.Time =>
        val builder = new TimeBuilder(field)
        (
          builder,
          rs =>
            tryObject(rs, column.ordinal, classOf[LocalTime]) match
              case Some(Some(value)) => builder.add(value.toNanoOfDay / 1000L)
              case Some(None) => builder.addAbsent()
              case None =>
                val value =
                  try rs.getTime(column.ordinal, utcCalendar())
                  catch
                    case _: SQLException | _: UnsupportedOperationException =>
                      rs.getTime(column.ordinal)
                if rs.wasNull then builder.addAbsent()
                else
                  Option(value) match
                    case Some(time) => builder.add(timeMicros(time))
                    case None => builder.addAbsent(),
        )
      case ColumnKind.Timestamp =>
        val builder = new TimestampBuilder(field)
        if column.sqlType == Types.TIMESTAMP_WITH_TIMEZONE then
          (
            builder,
            rs =>
              read(rs, column.ordinal)(rs.getObject)(
                value => builder.add(timestampWithZoneMicros(value, column)),
                builder.addAbsent(),
              ),
          )
        else
          (
            builder,
            rs =>
              tryObject(rs, column.ordinal, classOf[LocalDateTime]) match
                case Some(Some(value)) => builder.add(localDateTimeMicros(value, column))
                case Some(None) => builder.addAbsent()
                case None =>
                  val value =
                    try rs.getTimestamp(column.ordinal, utcCalendar())
                    catch
                      case _: SQLException | _: UnsupportedOperationException =>
                        rs.getTimestamp(column.ordinal)
                  if rs.wasNull then builder.addAbsent()
                  else
                    Option(value) match
                      case Some(timestamp) => builder.add(timestampMicros(timestamp, column))
                      case None => builder.addAbsent(),
          )
      case ColumnKind.Binary =>
        val builder = new BinaryBuilder(field)
        (
          builder,
          rs =>
            read(rs, column.ordinal)(rs.getBytes)(
              value => builder.add(BinaryBytes(value)),
              builder.addAbsent(),
            ),
        )
      case ColumnKind.Uuid =>
        val builder = new UuidBuilder(field)
        (
          builder,
          rs =>
            read(rs, column.ordinal)(rs.getObject)(
              value => addUuid(builder, value, column),
              builder.addAbsent(),
            ),
        )

  private def read[A](
      rs: ResultSet,
      ordinal: Int,
  )(get: Int => A)(present: A => Unit, absent: => Unit): Unit =
    val value = get(ordinal)
    if rs.wasNull then absent
    else
      Option(value) match
        case Some(found) => present(found)
        case None => absent

  private def decimalUnscaled(
      value: java.math.BigDecimal,
      field: ColumnField,
      precision: Int,
      scale: Int,
  ): Long =
    val scaled =
      try value.setScale(scale, java.math.RoundingMode.UNNECESSARY)
      catch
        case _: ArithmeticException =>
          throw ScarletFailure.user(
            s"column ${field.name}: decimal value $value does not fit scale $scale",
          )
    val unscaled =
      try scaled.unscaledValue().longValueExact()
      catch
        case _: ArithmeticException =>
          throw ScarletFailure.user(
            s"column ${field.name}: decimal value $value does not fit precision $precision",
          )
    if !DecimalRules.fits(unscaled, precision) then
      throw ScarletFailure.user(
        s"column ${field.name}: decimal value $value does not fit precision $precision",
      )
    unscaled

  /** `None` when the driver does not support the typed object view, `Some(None)` for SQL NULL. */
  private def tryObject[A](
      rs: ResultSet,
      ordinal: Int,
      cls: Class[A],
  ): Option[Option[A]] =
    try
      val value = rs.getObject(ordinal, cls)
      Some(if rs.wasNull then None else Option(value))
    catch case _: SQLException | _: UnsupportedOperationException => None

  private def utcCalendar(): Calendar =
    Calendar.getInstance(TimeZone.getTimeZone("UTC"), Locale.ROOT)

  private def checkedDay(day: Long, column: JdbcColumn): Int =
    if day < Int.MinValue.toLong || day > Int.MaxValue.toLong then
      throw ScarletFailure.user(s"column ${column.field.name}: date is outside Scarlet's range")
    day.toInt

  /**
   * A UTC-epoch-millis `java.sql.Date` has an exact day multiple; a driver-normalized local date
   * uses the JVM calendar and is recovered by `toLocalDate`.
   */
  private def dateDays(value: java.sql.Date, column: JdbcColumn): Int =
    val millis = value.getTime
    val day =
      if millis % 86_400_000L == 0L then Math.floorDiv(millis, 86_400_000L)
      else value.toLocalDate.toEpochDay
    checkedDay(day, column)

  private def timeMicros(value: java.sql.Time): Long =
    val calendar = utcCalendar()
    calendar.setTimeInMillis(value.getTime)
    val hours = calendar.get(Calendar.HOUR_OF_DAY).toLong
    val minutes = calendar.get(Calendar.MINUTE).toLong
    val seconds = calendar.get(Calendar.SECOND).toLong
    val millis = calendar.get(Calendar.MILLISECOND).toLong
    (((hours * 60L + minutes) * 60L + seconds) * 1000L + millis) * 1000L

  private def timestampMicros(value: java.sql.Timestamp, column: JdbcColumn): Long =
    micros(value.toInstant, column)

  private def localDateTimeMicros(value: LocalDateTime, column: JdbcColumn): Long =
    micros(value.toInstant(ZoneOffset.UTC), column)

  private def timestampWithZoneMicros(value: Object, column: JdbcColumn): Long =
    value match
      case moment: OffsetDateTime => micros(moment.toInstant, column)
      case moment: ZonedDateTime => micros(moment.toInstant, column)
      case moment: Instant => micros(moment, column)
      case moment: java.sql.Timestamp => micros(moment.toInstant, column)
      case moment: LocalDateTime => micros(moment.toInstant(ZoneOffset.UTC), column)
      case other =>
        throw ScarletFailure.unsupported(
          s"column ${column.field.name} has SQL type ${column.label} but value " +
            s"${other.getClass.getName} is not a zoned timestamp",
        )

  private def micros(instant: Instant, column: JdbcColumn): Long =
    try
      Math.addExact(
        Math.multiplyExact(instant.getEpochSecond, 1_000_000L),
        (instant.getNano / 1000).toLong,
      )
    catch
      case _: ArithmeticException =>
        throw ScarletFailure.user(
          s"column ${column.field.name}: timestamp is outside Scarlet's range",
        )

  private def addUuid(builder: UuidBuilder, value: Object, column: JdbcColumn): Unit =
    value match
      case id: UUID => builder.add(id.getMostSignificantBits, id.getLeastSignificantBits)
      case text: String if column.typeName.equalsIgnoreCase("UUID") =>
        val parsed =
          try UuidRule.parse(text)
          catch
            case error: IllegalArgumentException =>
              throw ScarletFailure.unsupported(
                s"column ${column.field.name} has SQL type ${column.label} but value '$text' " +
                  "is not a UUID",
                error,
              )
        builder.add(parsed._1, parsed._2)
      case other =>
        throw ScarletFailure.unsupported(
          s"column ${column.field.name} has SQL type ${column.label} but value " +
            s"${other.getClass.getName} is not a java.util.UUID",
        )

private[io] final class JdbcResultSetSource(
    resultSet: ResultSet,
    val schema: Vector[ColumnField],
    columns: Vector[JdbcColumn],
    chunkRows: Int,
) extends TableSource:

  private val claimed = new java.util.concurrent.atomic.AtomicBoolean(false)

  def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
    if !claimed.compareAndSet(false, true) then
      throw ScarletFailure.user("a JDBC ResultSet source can be scanned only once")
    try
      limit.foreach { rows =>
        if rows < 0L then throw ScarletFailure.user(s"limit $rows must not be negative")
      }
      val order = Projection.order(schema, projection.map(_.toVector))
      val columnArray = columns.toArray
      val selected = order.map(index => columnArray(index))
      val prepared = JdbcPlan.prepare(selected)
      val batches =
        new JdbcBatches(resultSet, prepared.builders, prepared.readers, chunkRows, limit)
      BatchCursor.fromInputs(batches, limit)
    catch
      case error =>
        try resultSet.close()
        catch case closing => error.addSuppressed(closing)
        throw error
