package com.ewoodbury.scarlet.execution

import java.sql.{Connection, DriverManager, ResultSet}

import org.duckdb.{DuckDBAppender, DuckDBConnection}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Decimal38, DecimalRules, WideFields}

/**
 * Loads wide tables into an in-memory DuckDB and runs the same SQL. Integer columns named in
 * `dates` are stored as dates so a `date` literal still compares, and then a date in the result is
 * a day count too. This is a test oracle, not a production backend.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.While",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.OptionPartial",
    "org.wartremover.warts.Throw",
    "org.wartremover.warts.DefaultArguments",
  ),
)
private[execution] object DuckConformance:

  def query(
      sql: String,
      tables: Map[String, Dataset[Row]],
      dates: Set[String] = Set.empty,
  ): List[Vector[Cell]] =
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      referenced(sql, tables).foreach { (name, rows) =>
        load(connection, name, rows, dates)
      }
      val statement = connection.createStatement()
      try
        val results = statement.executeQuery(sql)
        try read(results, dates.isEmpty)
        finally results.close()
      finally statement.close()
    finally connection.close()

  /**
   * The tables the SQL names. Suites share one table map across queries, and some maps hold a
   * table of more than 131,072 rows that most of the queries never read. Loading every table into
   * DuckDB for each query made those suites spend minutes in row-by-row inserts. A name that
   * appears only as a column or inside a string literal is loaded too, which costs time but cannot
   * change the answer. If no table name appears, every table is loaded as before.
   */
  private def referenced(
      sql: String,
      tables: Map[String, Dataset[Row]],
  ): Map[String, Dataset[Row]] =
    val words = sql.toLowerCase(java.util.Locale.ROOT).split("[^a-z0-9_]").toSet
    val used = tables.filter((name, _) => words.contains(name.toLowerCase(java.util.Locale.ROOT)))
    if used.isEmpty then tables else used

  private def load(
      connection: Connection,
      name: String,
      rows: Dataset[Row],
      dates: Set[String],
  ): Unit =
    val fields = WideFields
      .known(rows.plan)
      .getOrElse(throw new IllegalArgumentException(s"table $name has no wide schema"))
    val collected = rows.collect().toList
    val columns = fields
      .map { field =>
        val sqlType =
          if dates.contains(field.name) then "DATE" else typeSql(field.kind)
        s"${quote(field.name)} $sqlType"
      }
      .mkString(", ")
    val ddl = s"create table ${quote(name)} ($columns)"
    val statement = connection.createStatement()
    try statement.execute(ddl)
    finally statement.close()
    if collected.nonEmpty then
      // A prepared-statement batch of 200,000 rows took about 19s. The appender loads that
      // table in about a tenth of a second, which is what keeps this oracle inside the gates job.
      val appender = connection
        .unwrap(classOf[DuckDBConnection])
        .createAppender(DuckDBConnection.DEFAULT_SCHEMA, name)
      try
        collected.foreach { row =>
          val _ = appender.beginRow()
          var ordinal = 0
          while (ordinal < fields.size) {
            append(appender, fields(ordinal), row.cells(ordinal), dates)
            ordinal += 1
          }
          val _ = appender.endRow()
        }
      finally appender.close()

  private def append(
      appender: DuckDBAppender,
      field: ColumnField,
      cell: Cell,
      dates: Set[String],
  ): Unit =
    val _ = cell match
      case Cell.Null => appender.appendNull()
      case Cell.Int32(value) if dates.contains(field.name) =>
        appender.append(java.time.LocalDate.ofEpochDay(value.toLong))
      case Cell.Int32(value) => appender.append(value)
      case Cell.Int64(value) => appender.append(value)
      case Cell.Float64(value) => appender.append(value)
      case Cell.Float32(value) => appender.append(value)
      case Cell.Bool(value) => appender.append(value)
      case Cell.Utf8(value) => appender.append(value)
      case Cell.Decimal(_, scale, unscaled) =>
        appender.append(java.math.BigDecimal.valueOf(unscaled, scale))
      case Cell.WideDecimal(_, scale, unscaled) =>
        appender.append(new java.math.BigDecimal(unscaled, scale))
      case Cell.Date(days) =>
        appender.append(java.time.LocalDate.ofEpochDay(days.toLong))
      case Cell.Timestamp(micros) => appender.append(localTimestamp(micros))
      case Cell.Time(micros) =>
        appender.append(java.time.LocalTime.ofNanoOfDay(micros * 1000L))
      case Cell.Binary(_) | Cell.Uuid(_, _) | Cell.Struct(_) | Cell.List(_) | Cell.Map(_) =>
        throw new IllegalArgumentException(s"$cell is not supported")

  private def typeSql(kind: ColumnKind): String = kind match
    case ColumnKind.Unsupported(reason) => throw new IllegalArgumentException(reason)
    case ColumnKind.Int32 => "INTEGER"
    case ColumnKind.Int64 => "BIGINT"
    case ColumnKind.Float64 => "DOUBLE"
    case ColumnKind.Float32 => "FLOAT"
    case ColumnKind.Bool => "BOOLEAN"
    case ColumnKind.Utf8 => "VARCHAR"
    case ColumnKind.Decimal(precision, scale) => s"DECIMAL($precision, $scale)"
    case ColumnKind.Date => "DATE"
    case ColumnKind.Timestamp => "TIMESTAMP"
    case ColumnKind.Time => "TIME"
    case ColumnKind.Binary | ColumnKind.Uuid | ColumnKind.Struct(_) | ColumnKind.List(_) |
        ColumnKind.Map(_, _) =>
      throw new IllegalArgumentException(s"$kind is not supported")

  private def read(results: ResultSet, typed: Boolean): List[Vector[Cell]] =
    val meta = results.getMetaData
    val width = meta.getColumnCount
    val rows = Vector.newBuilder[Vector[Cell]]
    while (results.next()) {
      val cells = Vector.newBuilder[Cell]
      var ordinal = 1
      while (ordinal <= width) {
        cells += cellOf(results, meta, ordinal, typed)
        ordinal += 1
      }
      rows += cells.result()
    }
    rows.result().toList

  private def cellOf(
      results: ResultSet,
      meta: java.sql.ResultSetMetaData,
      ordinal: Int,
      typed: Boolean,
  ): Cell =
    val raw = results.getObject(ordinal)
    if (raw == null || results.wasNull) then Cell.Null
    else
      meta.getColumnType(ordinal) match
        case java.sql.Types.INTEGER | java.sql.Types.SMALLINT | java.sql.Types.TINYINT =>
          Cell.Int32(results.getInt(ordinal))
        case java.sql.Types.BIGINT => Cell.Int64(results.getLong(ordinal))
        case java.sql.Types.DOUBLE | java.sql.Types.FLOAT | java.sql.Types.REAL =>
          Cell.Float64(results.getDouble(ordinal))
        case java.sql.Types.BOOLEAN | java.sql.Types.BIT => Cell.Bool(results.getBoolean(ordinal))
        case java.sql.Types.VARCHAR | java.sql.Types.CHAR | java.sql.Types.LONGVARCHAR =>
          Cell.Utf8(results.getString(ordinal))
        case java.sql.Types.DECIMAL | java.sql.Types.NUMERIC =>
          decimalCell(results.getBigDecimal(ordinal))
        case java.sql.Types.DATE =>
          // `getDate` counts days before 1582 in the Julian calendar.
          val day = raw match
            case value: java.time.LocalDate => value.toEpochDay.toInt
            case other =>
              throw new IllegalArgumentException(s"unsupported duckdb date ${other.getClass}")
          if typed then Cell.Date(day) else Cell.Int32(day)
        case java.sql.Types.TIMESTAMP | java.sql.Types.TIMESTAMP_WITH_TIMEZONE =>
          timestampCell(raw)
        case java.sql.Types.TIME | java.sql.Types.TIME_WITH_TIMEZONE =>
          timeCell(raw)
        case java.sql.Types.ARRAY =>
          valueCell(raw, typed)
        case _ =>
          valueCell(raw, typed)

  private def valueCell(raw: AnyRef, typed: Boolean): Cell = raw match
    case null => Cell.Null
    case array: java.sql.Array =>
      val content = array.getArray
      if content == null then Cell.Null
      else
        val length = java.lang.reflect.Array.getLength(content)
        Cell.List(
          Vector.tabulate(length)(index =>
            valueCell(java.lang.reflect.Array.get(content, index), typed),
          ),
        )
    case value: java.lang.Integer => Cell.Int32(value.intValue())
    case value: java.lang.Short => Cell.Int32(value.intValue())
    case value: java.lang.Byte => Cell.Int32(value.intValue())
    case value: java.lang.Long => Cell.Int64(value.longValue())
    case value: java.lang.Double => Cell.Float64(value.doubleValue())
    case value: java.lang.Float => Cell.Float32(value.floatValue())
    case value: java.lang.Boolean => Cell.Bool(value.booleanValue())
    case value: java.math.BigDecimal => decimalCell(value)
    case value: java.math.BigInteger => Cell.Int64(value.longValueExact())
    case value: String => Cell.Utf8(value)
    case value: java.time.LocalDateTime => timestampCell(value)
    case value: java.sql.Timestamp => timestampCell(value)
    case value: java.time.LocalTime => timeCell(value)
    case value: java.sql.Time => timeCell(value)
    case value: java.time.LocalDate =>
      if typed then Cell.Date(value.toEpochDay.toInt) else Cell.Int32(value.toEpochDay.toInt)
    case value: java.sql.Date =>
      val day = value.toLocalDate.toEpochDay.toInt
      if typed then Cell.Date(day) else Cell.Int32(day)
    case other =>
      throw new IllegalArgumentException(s"unsupported duckdb type ${other.getClass}")

  private def localTimestamp(micros: Long): java.time.LocalDateTime =
    val seconds = Math.floorDiv(micros, 1_000_000L)
    val nanos = Math.floorMod(micros, 1_000_000L).toInt * 1000
    java.time.LocalDateTime.ofEpochSecond(seconds, nanos, java.time.ZoneOffset.UTC)

  private def timestampCell(raw: AnyRef): Cell = raw match
    case value: java.time.LocalDateTime =>
      val seconds = value.toEpochSecond(java.time.ZoneOffset.UTC)
      val extra = (value.getNano / 1000).toLong
      Cell.Timestamp(Math.addExact(Math.multiplyExact(seconds, 1_000_000L), extra))
    // The driver gives a timestamp without a zone as that wall clock time in the machine's zone.
    case value: java.sql.Timestamp => timestampCell(value.toLocalDateTime)
    case other =>
      throw new IllegalArgumentException(s"unsupported duckdb timestamp ${other.getClass}")

  private def timeCell(raw: AnyRef): Cell = raw match
    case value: java.time.LocalTime => Cell.Time(value.toNanoOfDay / 1000L)
    case value: java.sql.Time => Cell.Time(value.toLocalTime.toNanoOfDay / 1000L)
    case other =>
      throw new IllegalArgumentException(s"unsupported duckdb time ${other.getClass}")

  private def decimalCell(value: java.math.BigDecimal): Cell =
    val stripped = value.stripTrailingZeros()
    val scaled = if stripped.scale < 0 then stripped.setScale(0) else stripped
    val scale = scaled.scale()
    val digits = math.max(scale + 1, scaled.precision)
    val limit =
      if digits > DecimalRules.MaxPrecision then Decimal38.MaxPrecision
      else DecimalRules.MaxPrecision
    Decimal38.cell(math.min(limit, digits), scale, scaled.unscaledValue)

  private def quote(name: String): String =
    "\"" + name.replace("\"", "\"\"") + "\""
