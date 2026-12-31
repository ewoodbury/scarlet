package com.ewoodbury.scarlet.io.internal

import java.sql.{ResultSet, ResultSetMetaData, SQLException, Types}
import java.time.*
import java.util.UUID

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

private[io] final case class JdbcColumn(
    field: ColumnField,
    ordinal: Int,
    sqlType: Int,
    typeName: String,
):
  def label: String = JdbcPlan.typeLabel(sqlType, typeName)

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
        s"column $name has SQL type ${typeLabel(sqlType, typeName)} with precision $precision and " +
          s"scale $scale; Scarlet decimals support precision 1..${DecimalRules.MaxPrecision} and " +
          "scale 0..precision",
      )

  private def unsupported(name: String, sqlType: Int, typeName: String): Nothing =
    throw ScarletFailure.unsupported(
      s"column $name has unsupported SQL type ${typeLabel(sqlType, typeName)}",
    )

  /** The `typeName (JDBC sqlType)` form, or plain `JDBC sqlType` when the driver gave no name. */
  def typeLabel(sqlType: Int, typeName: String): String =
    if typeName.nonEmpty then s"$typeName (JDBC $sqlType)" else s"JDBC $sqlType"

private[io] object JdbcReaders:

  def forColumn(column: JdbcColumn): (ColumnBuilder, ResultSet => Unit) =
    val field = column.field
    val ordinal = column.ordinal
    field.kind match
      case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
      case kind: ColumnKind.Nested => UnsupportedColumn.nested(kind)
      case ColumnKind.Int32 => primitive(new Int32Builder(field), _.getInt(ordinal))
      case ColumnKind.Int64 => primitive(new Int64Builder(field), _.getLong(ordinal))
      case ColumnKind.Float64 =>
        primitive(new Float64Builder(field), _.getDouble(ordinal))
      case ColumnKind.Float32 =>
        primitive(new Float32Builder(field), _.getFloat(ordinal))
      case ColumnKind.Bool => primitive(new BoolBuilder(field), _.getBoolean(ordinal))
      case ColumnKind.Utf8 => cells(new Utf8Builder(field), ordinal, _.getString, identity)
      case ColumnKind.Decimal(precision, scale) =>
        val builder = new DecimalBuilder(field, precision, scale)
        cells(
          builder,
          ordinal,
          _.getBigDecimal,
          value => decimalUnscaled(value, field, precision, scale),
        )
      case ColumnKind.Date =>
        val builder = new DateBuilder(field)
        objectThen(builder, column, classOf[LocalDate], _.getDate)(
          value => checkedDay(value.toEpochDay, column),
          date => dateDays(date, column),
        )
      case ColumnKind.Time =>
        val builder = new TimeBuilder(field)
        objectThen(builder, column, classOf[LocalTime], _.getTime)(
          value => value.toNanoOfDay / 1000L,
          time => time.toLocalTime.toNanoOfDay / 1000L,
        )
      case ColumnKind.Timestamp =>
        val builder = new TimestampBuilder(field)
        if column.sqlType == Types.TIMESTAMP_WITH_TIMEZONE then
          (
            builder,
            rs =>
              tryObject(rs, column.ordinal, classOf[OffsetDateTime]) match
                case ObjectView.Present(value) => builder.add(micros(value.toInstant, column))
                case ObjectView.Absent => builder.addAbsent()
                case ObjectView.Unsupported =>
                  tryObject(rs, column.ordinal, classOf[Instant]) match
                    case ObjectView.Present(value) => builder.add(micros(value, column))
                    case ObjectView.Absent => builder.addAbsent()
                    case ObjectView.Unsupported =>
                      timestampOrAbsent(rs, column, builder)(timestamp =>
                        micros(timestamp.toInstant, column),
                      ),
          )
        else
          (
            builder,
            rs =>
              tryObject(rs, column.ordinal, classOf[LocalDateTime]) match
                case ObjectView.Present(value) => builder.add(localDateTimeMicros(value, column))
                case ObjectView.Absent => builder.addAbsent()
                case ObjectView.Unsupported =>
                  timestampOrAbsent(rs, column, builder)(timestamp =>
                    localDateTimeMicros(timestamp.toLocalDateTime, column),
                  ),
          )
      case ColumnKind.Binary =>
        val builder = new BinaryBuilder(field)
        cells(builder, ordinal, _.getBytes, BinaryBytes(_))
      case ColumnKind.Uuid =>
        val builder = new UuidBuilder(field)
        (
          builder,
          rs =>
            val value = rs.getObject(column.ordinal)
            if rs.wasNull || value == null then builder.addAbsent()
            else addUuid(builder, value, column),
        )

  /** A primitive JDBC getter: `wasNull` after the get, same order as the typed readers. */
  private def primitive[V](
      builder: ValueBuilder[V],
      get: ResultSet => V,
  ): (ColumnBuilder, ResultSet => Unit) =
    (
      builder,
      rs =>
        val value = get(rs)
        if rs.wasNull then builder.addAbsent() else builder.add(value),
    )

  private def cells[A, V](
      builder: ValueBuilder[V],
      ordinal: Int,
      get: ResultSet => Int => A,
      store: A => V,
  ): (ColumnBuilder, ResultSet => Unit) =
    (
      builder,
      rs =>
        val value = get(rs)(ordinal)
        if rs.wasNull || value == null then builder.addAbsent()
        else builder.add(store(value)),
    )

  /** JDBC 4.2 object view, or the classic getter when the driver refuses that view. */
  private def objectThen[A, J, V](
      builder: ValueBuilder[V],
      column: JdbcColumn,
      cls: Class[A],
      get: ResultSet => Int => J,
  )(fromObject: A => V, fromJdbc: J => V): (ColumnBuilder, ResultSet => Unit) =
    (
      builder,
      rs =>
        tryObject(rs, column.ordinal, cls) match
          case ObjectView.Present(value) => builder.add(fromObject(value))
          case ObjectView.Absent => builder.addAbsent()
          case ObjectView.Unsupported =>
            val fallback = get(rs)(column.ordinal)
            if rs.wasNull || fallback == null then builder.addAbsent()
            else builder.add(fromJdbc(fallback)),
    )

  private def timestampOrAbsent(
      rs: ResultSet,
      column: JdbcColumn,
      builder: TimestampBuilder,
  )(fromTimestamp: java.sql.Timestamp => Long): Unit =
    val value = rs.getTimestamp(column.ordinal)
    if rs.wasNull || value == null then builder.addAbsent()
    else builder.add(fromTimestamp(value))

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

  /** The typed object view: unsupported, SQL NULL, or a present value, in getter order. */
  private enum ObjectView[+A]:
    case Unsupported
    case Absent
    case Present(value: A)

  private def tryObject[A](
      rs: ResultSet,
      ordinal: Int,
      cls: Class[A],
  ): ObjectView[A] =
    try
      val value = rs.getObject(ordinal, cls)
      if rs.wasNull || value == null then ObjectView.Absent else ObjectView.Present(value)
    catch case _: SQLException | _: UnsupportedOperationException => ObjectView.Unsupported

  private def checkedDay(day: Long, column: JdbcColumn): Int =
    if day < Int.MinValue.toLong || day > Int.MaxValue.toLong then
      throw ScarletFailure.user(s"column ${column.field.name}: date is outside Scarlet's range")
    day.toInt

  private def dateDays(value: java.sql.Date, column: JdbcColumn): Int =
    checkedDay(value.toLocalDate.toEpochDay, column)

  private def localDateTimeMicros(value: LocalDateTime, column: JdbcColumn): Long =
    micros(value.toInstant(ZoneOffset.UTC), column)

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
    catch case error => Closeables.closeAfterFailure(resultSet, error)
