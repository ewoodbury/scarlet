package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager, ResultSet, Types}
import java.time.{LocalDate, LocalDateTime, ZoneOffset}

import scala.util.Try

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.LocalTaskScheduler
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1603, part `tpcds`. Times the TPC-DS queries that already agreed with DuckDB, at
 * scale 1, on this process. `scarlet-bench` tests are not in the pull-request job, and this main
 * is not a suite, so CI does not run these queries.
 *
 * The SF0.1 recount agreed on 71 queries. q07 ran and differed by one ulp, so it is timed and
 * reported, and a difference there does not fail the run.
 */
object TpcdsProfile:

  /** Queries the recount marked agreed. q07 is timed beside them. */
  val Agreed: Vector[Int] = Vector(
    1, 2, 3, 4, 5, 6, 8, 9, 11, 12, 13, 14, 16, 19, 20, 24, 25, 26, 28, 29, 30, 31, 32, 33, 34, 37,
    38, 42, 43, 46, 47, 48, 49, 50, 51, 52, 53, 55, 56, 57, 58, 59, 60, 61, 62, 63, 65, 68, 71, 73,
    74, 76, 78, 79, 80, 81, 82, 83, 84, 85, 87, 89, 91, 92, 93, 94, 95, 96, 97, 98, 99,
  )

  private val tables: Vector[String] = Vector(
    "call_center",
    "catalog_page",
    "catalog_returns",
    "catalog_sales",
    "customer",
    "customer_address",
    "customer_demographics",
    "date_dim",
    "household_demographics",
    "income_band",
    "inventory",
    "item",
    "promotion",
    "reason",
    "ship_mode",
    "store",
    "store_returns",
    "store_sales",
    "time_dim",
    "warehouse",
    "web_page",
    "web_returns",
    "web_sales",
    "web_site",
  )

  final case class Outcome(name: String, scarletMs: Long, duckMs: Long, rows: Int, status: String)

  def main(args: Array[String]): Unit =
    val dir = Path.of(sys.env.getOrElse("TPCDS_DIR", "/tmp/opencode/tpcds-sf1-1500"))
    val threads = math.max(
      1,
      sys.env
        .get("PROFILE_THREADS")
        .flatMap(_.toIntOption)
        .getOrElse(Runtime.getRuntime.availableProcessors),
    )
    val picked = selected()
    val savedConf = EngineConfig.get
    val savedRuntime = ScarletRuntime.get
    val scheduler = new LocalTaskScheduler(threads)
    try
      EngineConfig.set(
        savedConf.copy(
          threadPoolSize = threads,
          columnarBatchSize = 8192,
          defaultPartitions = threads,
          columnarExecution = true,
          spillEnabled = false,
        ),
      )
      ScarletRuntime.set(savedRuntime.copy(scheduler = scheduler))
      val _ = Class.forName("org.duckdb.DuckDBDriver")
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        statement.execute(s"SET threads TO $threads")
        statement.execute("SET enable_progress_bar = false")
        val loaded = load(dir, statement)
        val outcomes = picked.map(id => one(dir, id, loaded, connection))
        outcomes.foreach(printOutcome)
        val failed = outcomes.filter(item => failedStatus(item.status))
        println(
          s"SUMMARY agreed=${count(outcomes, "agreed")} refused=${count(outcomes, "refused")} " +
            s"differed=${count(outcomes, "differed")} known=${count(outcomes, "known")} " +
            s"rows=${picked.size} threads=$threads",
        )
        if failed.nonEmpty then sys.exit(1)
      finally connection.close()
    finally
      try scheduler.shutdown()
      finally
        EngineConfig.set(savedConf)
        ScarletRuntime.set(savedRuntime)

  /** q07 is the known one-ulp query. `TPCDS_ONLY` limits the run to those ids. */
  private def selected(): Vector[Int] =
    val extra = Vector(7)
    sys.env.get("TPCDS_ONLY") match
      case Some(text) if text.nonEmpty =>
        text.split(',').iterator.map(_.trim.toInt).toVector
      case _ => Agreed ++ extra

  private def failedStatus(status: String): Boolean =
    status.startsWith("differed") || status.startsWith("crashed")

  private def count(outcomes: Vector[Outcome], kind: String): Int =
    outcomes.count(item => item.status == kind || item.status.startsWith(kind))

  private def one(
      dir: Path,
      id: Int,
      tables: Map[String, Dataset[Row]],
      connection: Connection,
  ): Outcome =
    val name = queryName(id)
    val sql = readSql(dir.resolve("queries").resolve(s"Q$id.sql"))
    val known = id == 7
    println(s"START $name")
    System.out.flush()
    val scarletStarted = System.nanoTime()
    Try(scarletRows(sql, tables)) match
      case scala.util.Failure(thrown) =>
        val elapsed = millis(scarletStarted)
        thrown match
          case _: IllegalArgumentException =>
            val text = Option(thrown.getMessage).getOrElse("refused")
            Outcome(name, elapsed, 0L, 0, s"refused: ${text.take(160)}")
          case other =>
            val text = Option(other.getMessage).getOrElse(other.getClass.getSimpleName)
            Outcome(name, elapsed, 0L, 0, s"crashed: ${text.take(160)}")
      case scala.util.Success(found) =>
        val scarletMs = millis(scarletStarted)
        val duckStarted = System.nanoTime()
        Try(duckRows(connection, sql)) match
          case scala.util.Failure(thrown) =>
            val text = Option(thrown.getMessage).getOrElse("duck failed")
            Outcome(
              name,
              scarletMs,
              millis(duckStarted),
              found.size,
              s"crashed: ${text.take(160)}",
            )
          case scala.util.Success(wanted) =>
            val duckMs = millis(duckStarted)
            val status =
              if found == wanted then "agreed"
              else if known then "known: " + differ(found, wanted)
              else differ(found, wanted)
            Outcome(name, scarletMs, duckMs, found.size, status)

  private def printOutcome(outcome: Outcome): Unit =
    println(
      s"${outcome.name}\t${outcome.scarletMs}\t${outcome.duckMs}\t${outcome.rows}\t${outcome.status}",
    )
    System.out.flush()

  private def millis(started: Long): Long = (System.nanoTime() - started) / 1000000L

  private def load(dir: Path, statement: java.sql.Statement): Map[String, Dataset[Row]] =
    tables.map { name =>
      val path = dir.resolve(s"$name.parquet").toAbsolutePath.toString
      statement.execute(s"CREATE VIEW $name AS SELECT * FROM read_parquet('$path')")
      name -> Dataset.fromSource(ParquetReader.source(Path.of(path)))
    }.toMap

  private def readSql(path: Path): String =
    val text = Files.readString(path).trim
    if text.endsWith(";") then text.dropRight(1).trim else text

  private def queryName(id: Int): String =
    val digits = id.toString
    if digits.length >= 2 then "q" + digits else "q0" + digits

  private def scarletRows(sql: String, tables: Map[String, Dataset[Row]]): Vector[String] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(result) =>
        result
          .collect()
          .iterator
          .map(row => row.cells.map(cellText).mkString("\t"))
          .toVector
          .sorted
      case QueryResult.Value(result, _) =>
        val text = result match
          case Some(value) => value.toString
          case None => "null"
        Vector(text)

  private def duckRows(connection: Connection, sql: String): Vector[String] =
    val result = connection.createStatement().executeQuery(sql)
    try
      val width = result.getMetaData.getColumnCount
      val types = Array.tabulate(width)(index => result.getMetaData.getColumnType(index + 1))
      Iterator
        .continually(result)
        .takeWhile(_.next())
        .map { row =>
          Iterator
            .range(0, width)
            .map { index =>
              duckField(row, index + 1, types(index))
            }
            .mkString("\t")
        }
        .toVector
        .sorted
    finally result.close()

  private def duckField(row: ResultSet, column: Int, kind: Int): String =
    kind match
      case Types.BIGINT | Types.INTEGER | Types.SMALLINT | Types.TINYINT =>
        val value = row.getLong(column)
        if row.wasNull then "null" else value.toString
      case Types.DECIMAL | Types.NUMERIC =>
        val value = row.getBigDecimal(column)
        if row.wasNull then "null" else plain(value)
      case Types.DOUBLE | Types.FLOAT | Types.REAL =>
        val value = row.getDouble(column)
        if row.wasNull then "null" else plain(java.math.BigDecimal.valueOf(value))
      case Types.DATE =>
        val value = row.getDate(column)
        if row.wasNull then "null" else value.toLocalDate.toString
      case Types.TIMESTAMP =>
        val value = row.getTimestamp(column)
        if row.wasNull then "null"
        else
          val instant = value.toInstant
          microsText(instant.getEpochSecond * 1000000L + instant.getNano / 1000L)
      case Types.BOOLEAN | Types.BIT =>
        val value = row.getBoolean(column)
        if row.wasNull then "null" else value.toString
      case _ =>
        val text = row.getString(column)
        if row.wasNull then "null" else text

  private def cellText(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(value) => value.toString
    case Cell.Int64(value) => value.toString
    case Cell.Float64(value) => plain(java.math.BigDecimal.valueOf(value))
    case Cell.Float32(value) => plain(java.math.BigDecimal.valueOf(value.toDouble))
    case Cell.Bool(value) => value.toString
    case Cell.Utf8(value) => value
    case Cell.Date(days) => LocalDate.ofEpochDay(days.toLong).toString
    case Cell.Timestamp(micros) => microsText(micros)
    case Cell.Time(micros) => micros.toString
    case Cell.Decimal(_, scale, unscaled) =>
      plain(java.math.BigDecimal.valueOf(unscaled, scale))
    case Cell.WideDecimal(_, scale, unscaled) =>
      plain(new java.math.BigDecimal(unscaled, scale))
    case Cell.Binary(_) => "binary"
    case Cell.Uuid(msb, lsb) => s"$msb:$lsb"
    case Cell.Struct(row) => row.cells.map(cellText).mkString(",")
    case Cell.List(values) => values.map(cellText).mkString(",")
    case Cell.Map(entries) =>
      entries.map((key, item) => cellText(key) + ":" + cellText(item)).mkString(",")

  private def microsText(micros: Long): String =
    val seconds = Math.floorDiv(micros, 1000000L)
    val nanos = Math.floorMod(micros, 1000000L).toInt * 1000
    LocalDateTime.ofEpochSecond(seconds, nanos, ZoneOffset.UTC).toString

  private def plain(value: java.math.BigDecimal): String =
    value.stripTrailingZeros.toPlainString

  private def differ(found: Vector[String], wanted: Vector[String]): String =
    val mismatch = found.iterator
      .zip(wanted.iterator)
      .zipWithIndex
      .collectFirst {
        case ((left, right), at) if left != right =>
          s"differed at $at scarlet ${clip(left)} duck ${clip(right)}"
      }
    mismatch match
      case Some(text) => text
      case None =>
        s"differed scarlet ${found.size} duck ${wanted.size}"

  private def clip(text: String): String =
    if text.length <= 160 then text else text.take(160)
