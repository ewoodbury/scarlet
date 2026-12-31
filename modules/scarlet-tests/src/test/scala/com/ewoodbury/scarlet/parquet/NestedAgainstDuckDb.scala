package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager}

import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Runs a query on a Parquet file with Scarlet and with DuckDB, and compares the rows. */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
  ),
)
abstract class NestedAgainstDuckDb extends AnyFunSuite with Matchers with BeforeAndAfterAll:

  protected var dir: Path = null
  protected var connection: Connection = null

  override def beforeAll(): Unit =
    super.beforeAll()
    dir = Files.createTempDirectory("scarlet-parquet-nested")
    connection = DriverManager.getConnection("jdbc:duckdb:")

  override def afterAll(): Unit =
    try
      connection.close()
      val walk = Files.walk(dir)
      try walk.iterator().asScala.toVector.reverse.foreach(Files.delete)
      finally walk.close()
    finally super.afterAll()

  protected def execute(sql: String): Unit =
    val statement = connection.createStatement()
    try
      val _ = statement.execute(sql)
    finally statement.close()

  /** A value of DuckDB as text. The driver does not keep the order of a map, so it is sorted. */
  protected def text(value: Any): String = value match
    case null => "null"
    case row: java.sql.Struct =>
      row.getAttributes.toVector.map(text).mkString("{", ", ", "}")
    case values: java.sql.Array =>
      values.getArray match
        case items: Array[?] => items.toVector.map(text).mkString("[", ", ", "]")
        case other => fail(s"unexpected $other")
    case entries: java.util.Map[?, ?] =>
      entries.asScala.toVector
        .map((k, v) => s"${text(k)}=${text(v)}")
        .sorted
        .mkString("<", ", ", ">")
    case number: java.math.BigDecimal => number.stripTrailingZeros.toPlainString
    case at: java.sql.Timestamp => at.toLocalDateTime.toString
    case found: String => s"'$found'"
    case other => String.valueOf(other)

  protected def cell(value: Cell): String = value match
    case Cell.Null => "null"
    case Cell.Struct(row) => row.cells.map(cell).mkString("{", ", ", "}")
    case Cell.List(values) => values.map(cell).mkString("[", ", ", "]")
    case Cell.Map(entries) =>
      entries.map((k, v) => s"${cell(k)}=${cell(v)}").sorted.mkString("<", ", ", ">")
    case Cell.Int32(v) => text(v)
    case Cell.Int64(v) => text(v)
    case Cell.Float64(v) => text(v)
    case Cell.Float32(v) => text(v)
    case Cell.Bool(v) => text(v)
    case Cell.Utf8(v) => text(v)
    case Cell.Decimal(_, scale, v) => text(java.math.BigDecimal.valueOf(v, scale))
    case Cell.WideDecimal(_, scale, v) => text(new java.math.BigDecimal(v, scale))
    case Cell.Date(days) => java.time.LocalDate.ofEpochDay(days.toLong).toString
    case Cell.Timestamp(micros) =>
      java.time.LocalDateTime
        .ofEpochSecond(
          Math.floorDiv(micros, 1000000L),
          (Math.floorMod(micros, 1000000L) * 1000L).toInt,
          java.time.ZoneOffset.UTC,
        )
        .toString
    case Cell.Uuid(msb, lsb) => java.util.UUID(msb, lsb).toString
    case other => fail(s"unexpected $other")

  protected def duck(sql: String, path: Path): Vector[String] =
    val statement = connection.createStatement()
    try
      val rows = statement.executeQuery(s"with t as (select * from read_parquet('$path')) $sql")
      val width = rows.getMetaData.getColumnCount
      Iterator
        .continually(rows)
        .takeWhile(_.next())
        .map(row => (1 to width).map(at => text(row.getObject(at))).mkString("|"))
        .toVector
    finally statement.close()

  protected def run(sql: String, path: Path): Vector[String] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path)))) match
      case QueryResult.Rows(found) => found.collect().map(_.cells.map(cell).mkString("|")).toVector
      case QueryResult.Value(value, _) => Vector(value.fold("null")(found => text(found)))

  /**
   * Runs each query with columns, with the row engine and with spilling on. Fails with every query
   * that differs, so that one run shows all of them.
   */
  protected def same(path: Path, queries: String*): Unit =
    val before = EngineConfig.get
    val modes = Vector(
      "" -> before,
      "with the row engine: " -> before.copy(columnarExecution = false),
      "with spilling on: " -> before.copy(spillEnabled = true),
    )
    val asked = queries.map(sql => (sql, duck(sql, path)))
    val wrong = modes.flatMap { (mode, config) =>
      EngineConfig.set(config)
      try asked.flatMap((sql, expected) => different(path, sql, expected).map(mode + _))
      finally EngineConfig.set(before)
    }
    withClue(wrong.mkString(s"$path\n", "\n", "\n"))(wrong shouldBe empty)

  private def different(path: Path, sql: String, expected: Vector[String]): Option[String] =
    try
      val found = run(sql, path)
      if found == expected then None
      else
        val at = found.zipAll(expected, "no row", "no row").indexWhere(_ != _)
        Some(s"$sql\n  row $at: ${found.lift(at)}\n  not ${expected.lift(at)}")
    catch
      case error: Exception =>
        val from = error.getStackTrace.slice(2, 5).mkString(" < ")
        Some(s"$sql\n  ${error.getMessage} $from")

  protected def resource(name: String): Path =
    Path.of(getClass.getResource(s"/parquet/nested/$name").toURI)
