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
