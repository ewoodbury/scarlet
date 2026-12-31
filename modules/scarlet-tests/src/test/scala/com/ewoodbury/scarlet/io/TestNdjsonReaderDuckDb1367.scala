package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, File}
import java.nio.charset.StandardCharsets
import java.sql.DriverManager
import java.time.{LocalDate, LocalDateTime}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Assignment 1367: Scarlet's NDJSON reader against DuckDB-written files. A source table with
 * escapes, NULLs, large and negative numbers, -0.0, DATE and TIMESTAMP values is written with
 * DuckDB `COPY ... TO ... (FORMAT json)`, then read back with [[NdjsonReader]] under an explicit
 * schema and compared row by row with DuckDB's own `read_json` of the same file. Hand-written
 * lines cover key order, missing keys and `\u` escapes.
 */
class TestNdjsonReaderDuckDb1367 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("big", ColumnKind.Int64),
    ColumnField("d", ColumnKind.Float64),
    ColumnField("ok", ColumnKind.Bool),
    ColumnField("txt", ColumnKind.Utf8),
    ColumnField("day", ColumnKind.Date),
    ColumnField("moment", ColumnKind.Timestamp),
  )

  private val duckColumns =
    "'id':'INTEGER','big':'BIGINT','d':'DOUBLE','ok':'BOOLEAN','txt':'VARCHAR'," +
      "'day':'DATE','moment':'TIMESTAMP'"

  private def scarletFile(file: File): Vector[Vector[Cell]] =
    IoTestSupport.cellsOf(NdjsonReader.read(file.toPath, schema))

  private def scarletText(text: String): Vector[Vector[Cell]] =
    IoTestSupport.cellsOf(
      NdjsonReader.read(new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)), schema),
    )

  /** DuckDB's own read of the file, under the same column names and types. */
  private def duck(file: File): Vector[Vector[Cell]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val rs = connection
        .createStatement()
        .executeQuery(
          s"select * from read_json('${file.getAbsolutePath}', columns={$duckColumns}, auto_detect=false)",
        )
      try
        def cellAt(index: Int): Cell =
          val value = rs.getObject(index + 1)
          if value == null then Cell.Null
          else
            index match
              case 0 => Cell.Int32(rs.getInt(1))
              case 1 => Cell.Int64(rs.getLong(2))
              case 2 => Cell.Float64(rs.getDouble(3))
              case 3 => Cell.Bool(rs.getBoolean(4))
              case 4 => Cell.Utf8(rs.getString(5))
              case 5 =>
                value match
                  case date: LocalDate => Cell.Date(date.toEpochDay.toInt)
                  case other => fail(s"unexpected date type ${other.getClass}")
              case 6 =>
                value match
                  case moment: java.sql.Timestamp =>
                    val local = moment.toLocalDateTime
                    Cell.Timestamp(
                      local.atZone(java.time.ZoneOffset.UTC).toInstant.getEpochSecond * 1000000L +
                        local.getNano / 1000,
                    )
                  case other => fail(s"unexpected timestamp type ${other.getClass}")
              case other => fail(s"unexpected column $other")
        def loop(): Vector[Vector[Cell]] =
          if rs.next() then Vector.tabulate(7)(cellAt) +: loop()
          else Vector.empty
        loop()
      finally rs.close()
    finally connection.close()

  /** Writes the source table to `file` with DuckDB and returns the file. */
  private def duckWrite(file: File): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val _ = statement.execute(
          "create table src (id INTEGER, big BIGINT, d DOUBLE, ok BOOLEAN, txt VARCHAR, " +
            "day DATE, moment TIMESTAMP)",
        )
        val _ = statement.execute(
          "insert into src values " +
            "(1, 9223372036854775807, 1e300, true, 'a\"b' || chr(10) || 'c' || chr(9) || 'd héllo 😀', " +
            "DATE '2024-02-29', TIMESTAMP '2024-02-29 23:59:59.123456'), " +
            "(-2, -9223372036854775808, -0.0, false, '', DATE '1970-01-01', " +
            "TIMESTAMP '1970-01-01 00:00:00'), " +
            "(NULL, NULL, NULL, NULL, NULL, NULL, NULL), " +
            "(4, 42, -1.5, true, 'plain', DATE '1900-01-01', " +
            "TIMESTAMP '1969-12-31 23:59:59.999999'), " +
            "(5, -9223372036854775807, 0.0, false, 'trailing space ', DATE '2000-02-29', " +
            "TIMESTAMP '2000-02-29 12:00:00.000001')",
        )
        val _ = statement.execute(s"copy src to '${file.getAbsolutePath}' (FORMAT json)")
      finally statement.close()
    finally connection.close()

  "DuckDB-written JSON" should "read with escapes, NULLs, extremes and dates" in {
    val file = File.createTempFile("ndjson1367", ".json")
    try
      duckWrite(file)
      val expected = duck(file)
      expected should have size 5
      expected.headOption shouldBe Some(
        Vector(
          Cell.Int32(1),
          Cell.Int64(Long.MaxValue),
          Cell.Float64(1e300),
          Cell.Bool(true),
          Cell.Utf8("a\"b\nc\td héllo 😀"),
          Cell.Date(LocalDate.of(2024, 2, 29).toEpochDay.toInt),
          Cell.Timestamp(
            LocalDateTime
              .of(2024, 2, 29, 23, 59, 59, 123456000)
              .toInstant(
                java.time.ZoneOffset.UTC,
              )
              .getEpochSecond * 1000000L + 123456,
          ),
        ),
      )
      expected.drop(2).headOption shouldBe Some(Vector.fill(7)(Cell.Null))
      scarletFile(file) shouldBe expected
    finally file.delete()
  }

  "hand-written lines" should "agree on key order, missing keys and nulls" in {
    val text =
      "{\"txt\":\"first\",\"id\":1,\"d\":1.5}\n" +
        "{\"moment\":\"2024-01-02 03:04:05\",\"ok\":true,\"big\":42,\"id\":2}\n" +
        "{\"id\":3,\"big\":null,\"d\":null,\"ok\":null,\"txt\":null,\"day\":null,\"moment\":null}\n" +
        "{\"id\":4}\n"
    scarletText(text) shouldBe Vector(
      Vector(
        Cell.Int32(1),
        Cell.Null,
        Cell.Float64(1.5),
        Cell.Null,
        Cell.Utf8("first"),
        Cell.Null,
        Cell.Null,
      ),
      Vector(
        Cell.Int32(2),
        Cell.Int64(42L),
        Cell.Null,
        Cell.Bool(true),
        Cell.Null,
        Cell.Null,
        Cell.Timestamp(
          LocalDateTime
            .of(2024, 1, 2, 3, 4, 5)
            .toInstant(java.time.ZoneOffset.UTC)
            .toEpochMilli * 1000L,
        ),
      ),
      Vector(Cell.Int32(3), Cell.Null, Cell.Null, Cell.Null, Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(4), Cell.Null, Cell.Null, Cell.Null, Cell.Null, Cell.Null, Cell.Null),
    )
  }

  "hand-written lines" should "decode unicode escapes and surrogate pairs" in {
    val text =
      "{\"id\":1,\"txt\":\"caf\\u00e9 \\ud83d\\ude00 \\n \\/ \\\\ \\\"\"}\n" +
        "{\"id\":2,\"txt\":\"\\u0041\\u0042\"}\n"
    scarletText(text) shouldBe Vector(
      Vector(
        Cell.Int32(1),
        Cell.Null,
        Cell.Null,
        Cell.Null,
        Cell.Utf8("café 😀 \n / \\ \""),
        Cell.Null,
        Cell.Null,
      ),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null, Cell.Null, Cell.Utf8("AB"), Cell.Null, Cell.Null),
    )
  }

  "hand-written lines" should "decode date and timestamp text" in {
    scarletText(
      "{\"id\":1,\"day\":\"2024-02-29\",\"moment\":\"2024-02-29 23:59:59.123456\"}\n",
    ) shouldBe Vector(
      Vector(
        Cell.Int32(1),
        Cell.Null,
        Cell.Null,
        Cell.Null,
        Cell.Null,
        Cell.Date(LocalDate.of(2024, 2, 29).toEpochDay.toInt),
        Cell.Timestamp(
          LocalDateTime
            .of(2024, 2, 29, 23, 59, 59, 123456000)
            .toInstant(
              java.time.ZoneOffset.UTC,
            )
            .getEpochSecond * 1000000L + 123456,
        ),
      ),
    )
  }
