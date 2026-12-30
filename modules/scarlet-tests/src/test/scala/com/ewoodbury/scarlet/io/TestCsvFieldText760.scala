package com.ewoodbury.scarlet.io

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Assignment 760: bool, date, timestamp, time, and uuid CSV fields parse from their bytes through
 * [[com.ewoodbury.scarlet.io.internal.FieldText]] without a `String` per field, with the same
 * acceptance and error messages as the text parsers they replaced.
 */
class TestCsvFieldText760 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("flag", ColumnKind.Bool),
    ColumnField("d", ColumnKind.Date),
    ColumnField("ts", ColumnKind.Timestamp),
    ColumnField("tm", ColumnKind.Time),
    ColumnField("u", ColumnKind.Uuid),
  )

  private def read(text: String): Dataset[Row] =
    CsvReader.read(
      new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)),
      schema,
      ',',
      hasHeader = true,
      None,
    )

  private val numSchema = Vector(
    ColumnField("i", ColumnKind.Int32),
    ColumnField("j", ColumnKind.Int64),
    ColumnField("x", ColumnKind.Float64),
    ColumnField("dec", ColumnKind.Decimal(10, 2)),
    ColumnField("s", ColumnKind.Utf8),
  )

  private def readNum(text: String): Dataset[Row] =
    CsvReader.read(
      new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)),
      numSchema,
      ',',
      hasHeader = true,
      None,
    )

  private def readBytes(bytes: Array[Byte], fields: Vector[ColumnField] = schema): Dataset[Row] =
    CsvReader.read(new ByteArrayInputStream(bytes), fields, ',', hasHeader = true, None)

  private def row(fields: Vector[String]): String =
    s"flag,d,ts,tm,u\n${fields.mkString(",")}\n"

  private def bad(fields: Vector[String], expected: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy read(row(fields))
    thrown.getMessage should include("line 2")
    thrown.getMessage should include(expected)

  "byte-parsed kinds" should "read booleans, dates, timestamps, times, and uuids" in {
    val rows = IoTestSupport.cellsOf(
      read(
        "flag,d,ts,tm,u\n" +
          "true,2024-02-29,2024-02-29T23:59:59.999999,23:59:59.999999,550E8400-E29B-41D4-A716-446655440000\n" +
          "false,0001-01-01,0001-01-01 00:00:00,00:00:00,550e8400-e29b-41d4-a716-446655440000\n",
      ),
    )
    rows shouldBe Vector(
      Vector(
        Cell.Bool(true),
        Cell.Date(19782),
        Cell.Timestamp(1709251199999999L),
        Cell.Time(86399999999L),
        Cell.Uuid(0x550e8400e29b41d4L, 0xa716446655440000L),
      ),
      Vector(
        Cell.Bool(false),
        Cell.Date(-719162),
        Cell.Timestamp(-62135596800000000L),
        Cell.Time(0L),
        Cell.Uuid(0x550e8400e29b41d4L, 0xa716446655440000L),
      ),
    )
  }

  it should "keep empty fields null and quoted fields quoted" in {
    val rows = IoTestSupport.cellsOf(
      read(
        "flag,d,ts,tm,u\n\"true\",\"2024-01-15\",\"2024-01-15 12:30:45.5\",\"12:30:45.5\",550e8400-e29b-41d4-a716-446655440000\n,,,,\n",
      ),
    )
    rows.headOption shouldBe Some(
      Vector(
        Cell.Bool(true),
        Cell.Date(19737),
        Cell.Timestamp(1705321845500000L),
        Cell.Time(45045500000L),
        Cell.Uuid(0x550e8400e29b41d4L, 0xa716446655440000L),
      ),
    )
    rows.lift(1) shouldBe Some(Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Null, Cell.Null))
  }

  it should "reject invalid booleans, dates, timestamps, times, and uuids with the old messages" in {
    val bad = List(
      "yes,2024-01-15,2024-01-15T00:00:00,00:00:00,550e8400-e29b-41d4-a716-446655440000",
      "true,2023-02-29,2024-01-15T00:00:00,00:00:00,550e8400-e29b-41d4-a716-446655440000",
      "true,2024-01-15,2024-01-15T24:00:00,00:00:00,550e8400-e29b-41d4-a716-446655440000",
      "true,2024-01-15,2024-01-15T00:00:00,24:00:00,550e8400-e29b-41d4-a716-446655440000",
      "true,2024-01-15,2024-01-15T00:00:00,00:00:00,550e8400-e29b-41d4-a716-44665544000z",
      "true,2024-01-15,2024-01-15T00:00:00.1234567,00:00:00,550e8400-e29b-41d4-a716-446655440000",
    )
    bad.foreach { row =>
      val thrown = the[IllegalArgumentException] thrownBy read(s"flag,d,ts,tm,u\n$row\n")
      thrown.getMessage should include("line 2")
    }
    val boolError = the[IllegalArgumentException] thrownBy
      read(
        "flag,d,ts,tm,u\nyes,2024-01-15,2024-01-15T00:00:00,00:00:00,550e8400-e29b-41d4-a716-446655440000\n",
      )
    boolError.getMessage should include("'yes' is not true or false")
    val dateError = the[IllegalArgumentException] thrownBy
      read(
        "flag,d,ts,tm,u\ntrue,2023-02-29,2024-01-15T00:00:00,00:00:00,550e8400-e29b-41d4-a716-446655440000\n",
      )
    dateError.getMessage should include("not a DATE, expected YYYY-MM-DD")
    val uuidError = the[IllegalArgumentException] thrownBy
      read(
        "flag,d,ts,tm,u\ntrue,2024-01-15,2024-01-15T00:00:00,00:00:00,550e8400-e29b-41d4-a716-44665544000z\n",
      )
    uuidError.getMessage should include("is not a hex digit in a UUID text")
  }

  it should "keep the main messages for malformed byte-parsed fields" in {
    val good = Vector(
      "true",
      "2024-01-15",
      "2024-01-15T00:00:00",
      "00:00:00",
      "550e8400-e29b-41d4-a716-446655440000",
    )
    def withAt(index: Int, value: String): Vector[String] =
      val fields = good.toArray
      fields(index) = value
      fields.toVector
    bad(withAt(0, "True"), "'True' is not true or false")
    bad(withAt(0, "1"), "'1' is not true or false")
    bad(withAt(1, "2024-02-30"), "not a DATE, expected YYYY-MM-DD")
    bad(withAt(1, "2024-13-01"), "not a DATE, expected YYYY-MM-DD")
    bad(withAt(1, "0000-01-01"), "not a DATE, expected YYYY-MM-DD")
    bad(withAt(1, "2024/01/15"), "not a DATE, expected YYYY-MM-DD")
    bad(withAt(2, "2024-01-15T00:00:00."), "a TIMESTAMP fraction must be 1 to 6 digits")
    bad(withAt(2, "2024-01-15T00:00:00+00:00"), "not a TIMESTAMP")
    bad(withAt(2, "2024-01-15T00:00:60"), "not a TIMESTAMP")
    bad(withAt(3, "12:00:60"), "not a TIME, expected HH:MM:SS[.ffffff]")
    bad(withAt(3, "12:00:00.12.3"), "not a TIME, expected HH:MM:SS[.ffffff]")
    bad(withAt(4, "550e8400-e29b-41d4-a716-44665544000"), "is not a canonical UUID text")
    // A date or a date with a fraction is midnight, as on main.
    IoTestSupport.cellsOf(read(row(withAt(2, "2024-01-15")))).headOption shouldBe Some(
      Vector(
        Cell.Bool(true),
        Cell.Date(19737),
        Cell.Timestamp(1705276800000000L),
        Cell.Time(0L),
        Cell.Uuid(0x550e8400e29b41d4L, 0xa716446655440000L),
      ),
    )
    IoTestSupport.cellsOf(read(row(withAt(2, "2024-01-15.5")))).headOption.map(_.lift(2)) shouldBe
      Some(Some(Cell.Timestamp(1705276800500000L)))
    // A quoted empty field is null for a byte-parsed kind, as on main.
    IoTestSupport.cellsOf(read(row(withAt(1, "\"\"")))).headOption.map(_.lift(1)) shouldBe
      Some(Some(Cell.Null))
    IoTestSupport.cellsOf(read(row(withAt(4, "\"\"")))).headOption.map(_.lift(4)) shouldBe
      Some(Some(Cell.Null))
  }

  it should "keep the main messages for malformed numbers and quotes" in {
    def badNum(rowText: String, expected: String): Unit =
      val thrown = the[IllegalArgumentException] thrownBy readNum(s"i,j,x,dec,s\n$rowText\n")
      thrown.getMessage should include("line 2")
      thrown.getMessage should include(expected)
    badNum("2147483648,2,3.5,1.25,ok", "outside the Int32 range")
    badNum("1,9223372036854775808,3.5,1.25,ok", "outside the Int64 range")
    badNum("1.5,2,3.5,1.25,ok", "not a decimal digit")
    badNum("1,2,NaN,1.25,ok", "'NaN': not a number")
    badNum("1,2,Infinity,1.25,ok", "'Infinity': not a number")
    badNum("1,2,3.5,1.234,ok", "more than 2 fractional digits")
    badNum("1,2,3.5,abc,ok", "no integer digits")
    badNum(",, , ,ok", "column x: ' ': not a number")
    val truncated = the[IllegalArgumentException] thrownBy read(
      "flag,d,ts,tm,u\n\"true,2024-01-15\n",
    )
    truncated.getMessage should include("unterminated quoted field")
    val junk = the[IllegalArgumentException] thrownBy
      read(
        "flag,d,ts,tm,u\n\"true\"x,2024-01-15,2024-01-15T00:00:00,00:00:00,550e8400-e29b-41d4-a716-446655440000\n",
      )
    junk.getMessage should include("unexpected text after the closing quote")
  }

  it should "decode invalid UTF-8 the way main does" in {
    val header = "flag,d,ts,tm,u\n".getBytes(StandardCharsets.UTF_8)
    val badBool = header ++ Array(0xff.toByte) ++
      ",2024-01-15,2024-01-15T00:00:00,00:00:00,550e8400-e29b-41d4-a716-446655440000\n".getBytes(
        StandardCharsets.UTF_8,
      )
    val thrown = the[IllegalArgumentException] thrownBy readBytes(badBool)
    thrown.getMessage should include("is not true or false")
    val headerNum = "i,j,x,dec,s\n".getBytes(StandardCharsets.UTF_8)
    val badUtf8 = headerNum ++ "1,2,3.5,1.25,".getBytes(StandardCharsets.UTF_8) ++
      Array(0xc3.toByte, 0x28.toByte) ++ "\n".getBytes(StandardCharsets.UTF_8)
    IoTestSupport.cellsOf(readBytes(badUtf8, numSchema)) shouldBe Vector(
      Vector(
        Cell.Int32(1),
        Cell.Int64(2),
        Cell.Float64(3.5),
        Cell.Decimal(10, 2, 125),
        Cell.Utf8("�("),
      ),
    )
  }
