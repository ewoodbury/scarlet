package com.ewoodbury.scarlet.io

import java.nio.file.Files
import java.sql.DriverManager
import java.time.{LocalDate, LocalDateTime, ZoneOffset}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 1059: CSV and NDJSON output of dates (pre-1970 and leap days), timestamps, booleans
 * and NULLs, read back by DuckDB and by Scarlet. Every shape compares the writer output against
 * both readers; expected cells are built from `LocalDate` / `LocalDateTime` values so the fixtures
 * cannot drift from the calendar. Duplicates and an empty input are included. All shapes agree, so
 * no production code changed.
 */
final class TestWriterDatesRoundTrip1059 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    com.ewoodbury.scarlet.execution.ExecutionModuleSupport.initialize()

  private val mainSchema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("day", ColumnKind.Date),
    ColumnField("moment", ColumnKind.Timestamp),
    ColumnField("flag", ColumnKind.Bool),
  )

  private def day(year: Int, month: Int, dayOfMonth: Int): Int =
    LocalDate.of(year, month, dayOfMonth).toEpochDay.toInt

  private def micros(
      year: Int,
      month: Int,
      dayOfMonth: Int,
      hour: Int,
      minute: Int,
      second: Int,
  ): Long =
    LocalDateTime.of(year, month, dayOfMonth, hour, minute, second).toEpochSecond(ZoneOffset.UTC) *
      1_000_000L

  private def micros(
      year: Int,
      month: Int,
      dayOfMonth: Int,
      hour: Int,
      minute: Int,
      second: Int,
      fraction: Long,
  ): Long =
    micros(year, month, dayOfMonth, hour, minute, second) + fraction

  private def d(year: Int, month: Int, dayOfMonth: Int): Cell =
    Cell.Date(day(year, month, dayOfMonth))

  private def ts(
      year: Int,
      month: Int,
      dayOfMonth: Int,
      hour: Int,
      minute: Int,
      second: Int,
      fraction: Long = 0L,
  ): Cell =
    Cell.Timestamp(micros(year, month, dayOfMonth, hour, minute, second, fraction))

  private def mainTable: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      WideInput.nullableDates(
        "day",
        Array(
          day(1900, 5, 6),
          day(1969, 12, 31),
          day(1970, 1, 1),
          day(2024, 2, 29),
          0,
          day(1970, 1, 1),
          day(1900, 1, 1),
          day(2024, 10, 4),
        ),
        Array(true, true, true, true, false, true, true, true),
      ),
      WideInput.nullableTimestamps(
        "moment",
        Array(
          micros(1969, 12, 31, 23, 59, 59, 500_000L),
          micros(1969, 12, 31, 23, 59, 59, 999_999L),
          0L,
          micros(2024, 2, 29, 23, 59, 58, 500_000L),
          0L,
          1000L,
          micros(1969, 12, 31, 0, 0, 0),
          micros(2024, 2, 29, 23, 59, 59, 999_999L),
        ),
        Array(true, true, true, true, true, false, true, true),
      ),
      WideInput.nullableBools(
        "flag",
        Array(true, false, true, false, true, true, false, true),
        Array(true, true, true, false, true, true, true, true),
      ),
    ),
    1,
  )

  private val mainExpected: Vector[Vector[Cell]] = Vector(
    Vector(Cell.Int32(1), d(1900, 5, 6), ts(1969, 12, 31, 23, 59, 59, 500_000L), Cell.Bool(true)),
    Vector(
      Cell.Int32(2),
      d(1969, 12, 31),
      ts(1969, 12, 31, 23, 59, 59, 999_999L),
      Cell.Bool(false),
    ),
    Vector(Cell.Int32(3), d(1970, 1, 1), ts(1970, 1, 1, 0, 0, 0), Cell.Bool(true)),
    Vector(Cell.Int32(4), d(2024, 2, 29), ts(2024, 2, 29, 23, 59, 58, 500_000L), Cell.Null),
    Vector(Cell.Int32(5), Cell.Null, ts(1970, 1, 1, 0, 0, 0), Cell.Bool(true)),
    Vector(Cell.Int32(6), d(1970, 1, 1), Cell.Null, Cell.Bool(true)),
    Vector(Cell.Int32(7), d(1900, 1, 1), ts(1969, 12, 31, 0, 0, 0), Cell.Bool(false)),
    Vector(Cell.Int32(8), d(2024, 10, 4), ts(2024, 2, 29, 23, 59, 59, 999_999L), Cell.Bool(true)),
  )

  private def duckCell(kind: ColumnKind, value: AnyRef): Cell = (kind, value) match
    case (ColumnKind.Int32, found: java.lang.Integer) => Cell.Int32(found.intValue())
    case (ColumnKind.Date, found: LocalDate) => Cell.Date(found.toEpochDay.toInt)
    case (ColumnKind.Timestamp, found: java.sql.Timestamp) =>
      val wall = found.toLocalDateTime
      Cell.Timestamp(wall.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + wall.getNano / 1000L)
    case (ColumnKind.Bool, found: java.lang.Boolean) => Cell.Bool(found.booleanValue())
    case (_, other) => fail(s"unexpected duckdb value $other")

  /** DuckDB `read_csv` / `read_json` of a written file, in file order. */
  private def duckRows(
      path: java.nio.file.Path,
      kind: String,
      schema: Vector[ColumnField],
      header: Boolean,
      delimiter: Char = ',',
  ): Vector[Vector[Cell]] =
    Class.forName("org.duckdb.DuckDBDriver")
    val columns = schema.map(field => s"'${field.name}':'${kindOf(field.kind)}'").mkString(", ")
    val source =
      if kind == "csv" then
        s"read_csv('${path.toAbsolutePath}', header=$header, auto_detect=false, delim='$delimiter', columns={$columns})"
      else s"read_json('${path.toAbsolutePath}', auto_detect=false, columns={$columns})"
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val rs = connection.createStatement().executeQuery(s"select * from $source")
      def rowCells(fields: Vector[ColumnField], ordinal: Int, soFar: Vector[Cell]): Vector[Cell] =
        fields.headOption match
          case Some(field) =>
            val found = rs.getObject(ordinal)
            val cell =
              if found == null then Cell.Null
              else duckCell(field.kind, found)
            rowCells(fields.drop(1), ordinal + 1, soFar :+ cell)
          case None => soFar
      def loop(): Vector[Vector[Cell]] =
        if rs.next() then rowCells(schema, 1, Vector.empty) +: loop()
        else Vector.empty
      loop()
    finally connection.close()

  private def kindOf(kind: ColumnKind): String = kind match
    case ColumnKind.Int32 => "INTEGER"
    case ColumnKind.Date => "DATE"
    case ColumnKind.Timestamp => "TIMESTAMP"
    case ColumnKind.Bool => "BOOLEAN"
    case other => fail(s"unexpected kind $other")

  private def withCsv(
      table: Dataset[Row],
      schema: Vector[ColumnField],
      expected: Vector[Vector[Cell]],
      header: Boolean = true,
      delimiter: Char = ',',
      duck: Boolean = true,
  ): Unit =
    val path = Files.createTempFile("scarlet-1059", ".csv")
    try
      CsvWriter.write(table, path, delimiter = delimiter, includeHeader = header)
      CsvReader
        .read(path, schema, delimiter = delimiter, hasHeader = header)
        .collect()
        .map(_.cells)
        .toVector shouldBe expected
      if duck then duckRows(path, "csv", schema, header, delimiter) shouldBe expected
    finally Files.deleteIfExists(path)

  private def withJson(
      table: Dataset[Row],
      schema: Vector[ColumnField],
      expected: Vector[Vector[Cell]],
  ): Unit =
    val path = Files.createTempFile("scarlet-1059", ".json")
    try
      NdjsonWriter.write(table, path)
      NdjsonReader.read(path, schema).collect().map(_.cells).toVector shouldBe expected
      duckRows(path, "json", schema, header = true) shouldBe expected
    finally Files.deleteIfExists(path)

  "the mixed date, timestamp and boolean table" should "round-trip through CSV" in {
    withCsv(mainTable, mainSchema, mainExpected)
  }

  it should "round-trip through NDJSON" in {
    withJson(mainTable, mainSchema, mainExpected)
  }

  it should "round-trip through CSV without a header" in {
    withCsv(mainTable, mainSchema, mainExpected, header = false)
  }

  it should "round-trip through semicolon-delimited CSV" in {
    withCsv(mainTable, mainSchema, mainExpected, delimiter = ';')
  }

  "duplicate rows" should "stay duplicated in order" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 1, 1)),
        WideInput.nullableDates(
          "day",
          Array(day(2024, 2, 29), day(2024, 2, 29), day(1969, 12, 31)),
          Array(true, true, true),
        ),
        WideInput.timestamps(
          "moment",
          Array(
            micros(2024, 2, 29, 12, 0, 0),
            micros(2024, 2, 29, 12, 0, 0),
            micros(1969, 12, 31, 23, 59, 59, 999_999L),
          ),
        ),
        WideInput.bools("flag", Array(true, true, false)),
      ),
      1,
    )
    val expected = Vector(
      Vector(Cell.Int32(1), d(2024, 2, 29), ts(2024, 2, 29, 12, 0, 0), Cell.Bool(true)),
      Vector(Cell.Int32(1), d(2024, 2, 29), ts(2024, 2, 29, 12, 0, 0), Cell.Bool(true)),
      Vector(
        Cell.Int32(1),
        d(1969, 12, 31),
        ts(1969, 12, 31, 23, 59, 59, 999_999L),
        Cell.Bool(false),
      ),
    )
    withCsv(table, mainSchema, expected)
    withJson(table, mainSchema, expected)
  }

  "an empty input" should "round-trip through CSV" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.emptyIntArray),
        WideInput.nullableDates("day", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableTimestamps("moment", Array.emptyLongArray, Array.emptyBooleanArray),
        WideInput.nullableBools("flag", Array.emptyBooleanArray, Array.emptyBooleanArray),
      ),
      1,
    )
    withCsv(table, mainSchema, Vector.empty)
  }

  it should "round-trip through NDJSON" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.emptyIntArray),
        WideInput.nullableDates("day", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableTimestamps("moment", Array.emptyLongArray, Array.emptyBooleanArray),
        WideInput.nullableBools("flag", Array.emptyBooleanArray, Array.emptyBooleanArray),
      ),
      1,
    )
    withJson(table, mainSchema, Vector.empty)
  }

  "leap days" should "round-trip through both writers" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.dates(
          "day",
          Array(day(2000, 2, 29), day(2024, 2, 29), day(1900, 3, 1), day(1968, 2, 29)),
        ),
        WideInput.timestamps(
          "moment",
          Array(
            micros(2000, 2, 29, 0, 0, 0),
            micros(2024, 2, 29, 0, 0, 1),
            micros(1900, 3, 1, 0, 0, 0),
            micros(1968, 2, 29, 23, 59, 59),
          ),
        ),
      ),
      1,
    )
    val schema =
      Vector(ColumnField("day", ColumnKind.Date), ColumnField("moment", ColumnKind.Timestamp))
    val expected = Vector(
      Vector(d(2000, 2, 29), ts(2000, 2, 29, 0, 0, 0)),
      Vector(d(2024, 2, 29), ts(2024, 2, 29, 0, 0, 1)),
      Vector(d(1900, 3, 1), ts(1900, 3, 1, 0, 0, 0)),
      Vector(d(1968, 2, 29), ts(1968, 2, 29, 23, 59, 59)),
    )
    withCsv(table, schema, expected)
    withJson(table, schema, expected)
  }

  "timestamp fractions" should "round-trip at every width" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.timestamps(
          "moment",
          Array(
            micros(2024, 1, 15, 6, 0, 0, 500_000L),
            micros(2024, 1, 15, 6, 0, 0, 50_000L),
            micros(2024, 1, 15, 6, 0, 0, 5_000L),
            micros(2024, 1, 15, 6, 0, 0, 123_456L),
            micros(2024, 1, 15, 6, 0, 0),
            micros(1969, 12, 31, 23, 59, 59, 999_999L),
          ),
        ),
      ),
      1,
    )
    val schema = Vector(ColumnField("moment", ColumnKind.Timestamp))
    val expected = Vector(
      Vector(ts(2024, 1, 15, 6, 0, 0, 500_000L)),
      Vector(ts(2024, 1, 15, 6, 0, 0, 50_000L)),
      Vector(ts(2024, 1, 15, 6, 0, 0, 5_000L)),
      Vector(ts(2024, 1, 15, 6, 0, 0, 123_456L)),
      Vector(ts(2024, 1, 15, 6, 0, 0)),
      Vector(ts(1969, 12, 31, 23, 59, 59, 999_999L)),
    )
    withCsv(table, schema, expected)
    withJson(table, schema, expected)
  }

  "the writable year range" should "round-trip from 0001 to 9999" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.dates("day", Array(day(1, 1, 1), day(9999, 12, 31))),
        WideInput.timestamps(
          "moment",
          Array(micros(1, 1, 1, 0, 0, 0), micros(9999, 12, 31, 23, 59, 59, 999_999L)),
        ),
      ),
      1,
    )
    val schema =
      Vector(ColumnField("day", ColumnKind.Date), ColumnField("moment", ColumnKind.Timestamp))
    val expected = Vector(
      Vector(d(1, 1, 1), ts(1, 1, 1, 0, 0, 0)),
      Vector(d(9999, 12, 31), ts(9999, 12, 31, 23, 59, 59, 999_999L)),
    )
    withCsv(table, schema, expected)
    withJson(table, schema, expected)
  }

  "booleans with NULLs" should "round-trip through both writers" in {
    // A second column keeps a null row a real field: a single-column null row is a blank line,
    // which both readers skip.
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.nullableBools("flag", Array(true, false, true), Array(true, false, true)),
      ),
      1,
    )
    val schema = Vector(ColumnField("id", ColumnKind.Int32), ColumnField("flag", ColumnKind.Bool))
    val expected = Vector(
      Vector(Cell.Int32(1), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Bool(true)),
    )
    withCsv(table, schema, expected)
    withJson(table, schema, expected)
  }

  "all-null temporal rows" should "round-trip through both writers" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableDates("day", Array(0, 0), Array(false, false)),
        WideInput.nullableTimestamps("moment", Array(0L, 0L), Array(false, false)),
      ),
      1,
    )
    val schema =
      Vector(ColumnField("day", ColumnKind.Date), ColumnField("moment", ColumnKind.Timestamp))
    val expected = Vector(Vector(Cell.Null, Cell.Null), Vector(Cell.Null, Cell.Null))
    withCsv(table, schema, expected)
    withJson(table, schema, expected)
  }
