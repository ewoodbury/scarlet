package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row, ScarletUserFailure}
import com.ewoodbury.scarlet.io.internal.{CellStyle, CellText}

/**
  * Assignment 1322: malformed dates, times, and timestamps in text I/O raise
  * `ScarletUserFailure` with the messages unchanged. CSV reads go through `FieldText`, NDJSON
  * reads and CSV writes through `TemporalCodec`; both layers wrap the failure, preserving it as
  * the cause. Every case goes through a public entry point and asserts the exact class with
  * `getClass`, not just the `IllegalArgumentException` superclass.
  */
class TestTemporalIoErrors1322 extends AnyFlatSpec with Matchers:

  private val schema = Vector(
    ColumnField("d", ColumnKind.Date),
    ColumnField("ts", ColumnKind.Timestamp),
    ColumnField("tm", ColumnKind.Time),
  )

  private def stream(text: String): ByteArrayInputStream =
    new ByteArrayInputStream(text.getBytes(java.nio.charset.StandardCharsets.UTF_8))

  private def csv(text: String): Unit =
    CsvReader.read(stream(text), schema, ',', hasHeader = true, None)

  private def ndjson(text: String): Unit =
    NdjsonReader.read(stream(text), schema, None)

  private def expectWrapped(
      thrown: IllegalArgumentException,
      message: String,
      causeMessage: String,
  ): Unit =
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage should include(message)
    Option(thrown.getCause).isDefined shouldBe true
    thrown.getCause.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getCause.getMessage shouldBe causeMessage

  "CSV" should "refuse an invalid DATE as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      csv("d,ts,tm\n2024-02-30,2024-01-15T00:00:00,00:00:00\n")
    expectWrapped(
      thrown,
      "line 2, column d: '2024-02-30': not a DATE, expected YYYY-MM-DD",
      "not a DATE, expected YYYY-MM-DD",
    )
  }

  it should "refuse an invalid TIME as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      csv("d,ts,tm\n2024-01-15,2024-01-15T00:00:00,24:00:00\n")
    expectWrapped(
      thrown,
      "line 2, column tm: '24:00:00': not a TIME, expected HH:MM:SS[.ffffff]",
      "not a TIME, expected HH:MM:SS[.ffffff]",
    )
  }

  it should "refuse a TIMESTAMP fraction longer than six digits as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      csv("d,ts,tm\n2024-01-15,2024-01-15T00:00:00.1234567,00:00:00\n")
    expectWrapped(
      thrown,
      "line 2, column ts: '2024-01-15T00:00:00.1234567': a TIMESTAMP fraction must be 1 to 6 digits",
      "a TIMESTAMP fraction must be 1 to 6 digits",
    )
  }

  it should "refuse an invalid boolean and uuid as user failures" in {
    val boolSchema = Vector(ColumnField("flag", ColumnKind.Bool))
    val thrown = the[IllegalArgumentException] thrownBy
      CsvReader.read(stream("flag\nyes\n"), boolSchema, ',', hasHeader = true, None)
    expectWrapped(
      thrown,
      "line 2, column flag: 'yes': 'yes' is not true or false",
      "'yes' is not true or false",
    )
    val uuidSchema = Vector(ColumnField("u", ColumnKind.Uuid))
    val uuidThrown = the[IllegalArgumentException] thrownBy
      CsvReader.read(
        stream("u\n550e8400-e29b-41d4-a716-44665544000z\n"),
        uuidSchema,
        ',',
        hasHeader = true,
        None,
      )
    expectWrapped(
      uuidThrown,
      "line 2, column u: '550e8400-e29b-41d4-a716-44665544000z': 'z' is not a hex digit in a UUID text",
      "'z' is not a hex digit in a UUID text",
    )
  }

  "NDJSON" should "refuse an invalid DATE as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      ndjson("""{"d":"2023-02-29","ts":"2024-01-15T00:00:00","tm":"00:00:00"}""")
    expectWrapped(
      thrown,
      "line 1, column 'd': '2023-02-29': not a DATE, expected YYYY-MM-DD",
      "not a DATE, expected YYYY-MM-DD",
    )
  }

  it should "refuse an invalid TIME as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      ndjson("""{"d":"2024-01-15","ts":"2024-01-15T00:00:00","tm":"12:00:60"}""")
    expectWrapped(
      thrown,
      "line 1, column 'tm': '12:00:60': not a TIME, expected HH:MM:SS[.ffffff]",
      "not a TIME, expected HH:MM:SS[.ffffff]",
    )
  }

  it should "refuse a TIMESTAMP fraction longer than six digits as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      ndjson("""{"d":"2024-01-15","ts":"2024-01-15T00:00:00.1234567","tm":"00:00:00"}""")
    expectWrapped(
      thrown,
      "line 1, column 'ts': '2024-01-15T00:00:00.1234567': a TIMESTAMP fraction must be 1 to 6 digits",
      "a TIMESTAMP fraction must be 1 to 6 digits",
    )
  }

  "CSV writing" should "refuse a day outside the writable range as a user failure" in {
    val dataset: Dataset[Row] = Dataset.fromColumns(
      Vector(Column.date("d", Array(Int.MaxValue))),
    )
    val thrown = the[IllegalArgumentException] thrownBy
      CsvWriter.write(dataset, new ByteArrayOutputStream(), ',', includeHeader = true)
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage should include("a Date value has no CSV form")
    Option(thrown.getCause).isDefined shouldBe true
    thrown.getCause.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getCause.getMessage should include("is outside the writable range 0001..9999")
  }

  it should "refuse a time outside the writable range as a user failure" in {
    // Column.time validates at build time, so an out-of-range Time can only reach the writer
    // through the shared CellText formatting path.
    val style = CellStyle(
      nullText = "",
      plain = identity,
      text = identity,
      temporal = identity,
      binary = identity,
      uuid = identity,
    )
    val thrown = the[IllegalArgumentException] thrownBy
      CellText.format(Cell.Time(86_400_000_000L), 0, 0, style, "CSV")
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage should include("a Time value has no CSV form")
    Option(thrown.getCause).isDefined shouldBe true
    thrown.getCause.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getCause.getMessage shouldBe "86400000000 is not a TIME"
  }
