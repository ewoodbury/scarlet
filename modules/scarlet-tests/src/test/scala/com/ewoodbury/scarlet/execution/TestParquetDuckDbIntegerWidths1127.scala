package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1127: DuckDB-written small and unsigned integer columns. `TINYINT` and `SMALLINT`
 * ride on INT32 and agree with DuckDB, minima and maxima and NULLs included, as do `BIGINT`
 * columns. The unsigned widths read as the signed kind that holds them, and a value above the
 * range of `Int64` is refused rather than decoded as a negative number.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
final class TestParquetDuckDbIntegerWidths1127
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll:

  private var dir: Path = null
  private var connection: Connection = null

  private def intFields(kind: ColumnKind): Vector[ColumnField] =
    Vector(ColumnField("a", kind), ColumnField("b", kind))

  private val specs: Vector[(String, String, Vector[ColumnField])] = Vector(
    (
      "tiny",
      "SELECT CAST(-128 AS TINYINT) AS a, CAST(127 AS TINYINT) AS b " +
        "UNION ALL SELECT CAST(0 AS TINYINT), CAST(-1 AS TINYINT) " +
        "UNION ALL SELECT CAST(42 AS TINYINT), CAST(-42 AS TINYINT) " +
        "UNION ALL SELECT CAST(NULL AS TINYINT), CAST(NULL AS TINYINT)",
      intFields(ColumnKind.Int32),
    ),
    (
      "small",
      "SELECT CAST(-32768 AS SMALLINT) AS a, CAST(32767 AS SMALLINT) AS b " +
        "UNION ALL SELECT CAST(0 AS SMALLINT), CAST(-1 AS SMALLINT) " +
        "UNION ALL SELECT CAST(42 AS SMALLINT), CAST(-42 AS SMALLINT) " +
        "UNION ALL SELECT CAST(NULL AS SMALLINT), CAST(NULL AS SMALLINT)",
      intFields(ColumnKind.Int32),
    ),
    (
      "big",
      "SELECT CAST(-9223372036854775808 AS BIGINT) AS a, CAST(9223372036854775807 AS BIGINT) AS b " +
        "UNION ALL SELECT CAST(0 AS BIGINT), CAST(-1 AS BIGINT) " +
        "UNION ALL SELECT CAST(42 AS BIGINT), CAST(-42 AS BIGINT) " +
        "UNION ALL SELECT CAST(NULL AS BIGINT), CAST(NULL AS BIGINT)",
      intFields(ColumnKind.Int64),
    ),
    (
      "utiny",
      "SELECT CAST(255 AS UTINYINT) AS a, CAST(0 AS UTINYINT) AS b " +
        "UNION ALL SELECT CAST(128 AS UTINYINT), CAST(42 AS UTINYINT) " +
        "UNION ALL SELECT CAST(NULL AS UTINYINT), CAST(NULL AS UTINYINT)",
      intFields(ColumnKind.Int32),
    ),
    (
      "usmall",
      "SELECT CAST(65535 AS USMALLINT) AS a, CAST(0 AS USMALLINT) AS b " +
        "UNION ALL SELECT CAST(32768 AS USMALLINT), CAST(42 AS USMALLINT) " +
        "UNION ALL SELECT CAST(NULL AS USMALLINT), CAST(NULL AS USMALLINT)",
      intFields(ColumnKind.Int32),
    ),
    (
      "uint",
      "SELECT CAST(4294967295 AS UINTEGER) AS a, CAST(0 AS UINTEGER) AS b " +
        "UNION ALL SELECT CAST(2147483648 AS UINTEGER), CAST(42 AS UINTEGER) " +
        "UNION ALL SELECT CAST(NULL AS UINTEGER), CAST(NULL AS UINTEGER)",
      intFields(ColumnKind.Int64),
    ),
    (
      "ubig",
      "SELECT CAST(18446744073709551615 AS UBIGINT) AS a, CAST(0 AS UBIGINT) AS b " +
        "UNION ALL SELECT CAST(9223372036854775808 AS UBIGINT), CAST(42 AS UBIGINT) " +
        "UNION ALL SELECT CAST(NULL AS UBIGINT), CAST(NULL AS UBIGINT)",
      intFields(ColumnKind.Int64),
    ),
  )

  override def beforeAll(): Unit =
    super.beforeAll()
    dir = Files.createTempDirectory("scarlet-integer-widths-1127")
    connection = DriverManager.getConnection("jdbc:duckdb:")
    val statement = connection.createStatement()
    specs.foreach { (name, query, _) =>
      val path = dir.resolve(s"$name.parquet")
      val _ = statement.execute(s"COPY ($query) TO '$path' (FORMAT PARQUET)")
      statement.execute(s"CREATE VIEW $name AS SELECT * FROM read_parquet('$path')")
    }

  override def afterAll(): Unit =
    try
      connection.close()
      Files.list(dir).forEach(Files.delete)
      Files.delete(dir)
    finally super.afterAll()

  private def tables: Map[String, Dataset[Row]] =
    specs.map { (name, _, fields) =>
      name -> Dataset.fromSource(ParquetReader.source(dir.resolve(s"$name.parquet"), fields))
    }.toMap

  private def text(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(value) => s"$value"
    case Cell.Int64(value) => s"$value"
    case Cell.Float64(value) => s"$value"
    case Cell.Utf8(value) => value
    case other => fail(s"unexpected $other")

  private def duck(sql: String): Vector[String] =
    val rows = connection.createStatement().executeQuery(sql)
    val width = rows.getMetaData.getColumnCount
    Iterator
      .continually(rows)
      .takeWhile(_.next())
      .map(r =>
        (1 to width).map(i => Option(r.getObject(i)).fold("null")(v => s"$v")).mkString("|"),
      )
      .toVector

  private def check(sql: String): Unit =
    val found = Sql.run(sql, tables) match
      case QueryResult.Rows(rows) => rows.collect().map(_.cells.map(text).mkString("|")).toVector
      case other => fail(s"unexpected $other")
    val wanted = duck(sql)
    wanted.nonEmpty shouldBe true
    found.sorted shouldBe wanted.sorted

  private def refused(name: String, kindName: String): Unit =
    val thrown =
      try
        Sql.run(s"select a, b from $name", tables) match
          case QueryResult.Rows(rows) => val _ = rows.collect()
          case other => fail(s"unexpected $other")
        fail(s"expected $name to be refused")
      catch case e: IllegalArgumentException => e.getMessage
    thrown should include(kindName)

  "TINYINT columns" should "agree with DuckDB, including NULLs and filters" in {
    check("select a, b from tiny")
    check("select a, b from tiny where a < 0")
    check("select a, b from tiny where b > 100")
    check("select a, count(*) as c from tiny group by a")
  }

  "SMALLINT columns" should "agree with DuckDB, including NULLs and filters" in {
    check("select a, b from small")
    check("select a, b from small where a < 0")
    check("select a, b from small where b > 1000")
    check("select a, count(*) as c from small group by a")
  }

  "BIGINT columns" should "agree with DuckDB, including NULLs and filters" in {
    check("select a, b from big")
    check("select a, b from big where a < 0")
    check("select a, b from big where b > 1000")
    check("select a, count(*) as c from big group by a")
  }

  "unsigned integer columns" should "agree with DuckDB, including values above the signed range" in {
    for table <- Vector("utiny", "usmall", "uint") do
      check(s"select a, b from $table")
      check(s"select a, b from $table where a > 200")
      check(s"select min(a), max(a), count(a) from $table")
      check(s"select a, count(*) as c from $table group by a")
    check("select b from ubig")
  }

  "an unsigned value above the Int64 range" should "be refused by value rather than decoded as signed" in
    refused("ubig", "above the range of Int64")
