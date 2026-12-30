package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.nio.charset.StandardCharsets
import java.sql.Types
import java.time.LocalDate

import externaluser.JdbcTestSupport
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, ScarletUserFailure}

/**
 * Assignment 1237: the user-facing errors of the NDJSON reader, the CSV/NDJSON writers and the
 * JDBC `chunkRows` check reach the caller as `ScarletUserFailure`, with the messages unchanged
 * (including the `requirement failed: ` prefix that `require` used to add). Every case goes
 * through a public entry point and asserts the exact class with `getClass`, not just the
 * `IllegalArgumentException` superclass; rewrapped errors keep their cause.
 */
class TestTextIoErrors1237 extends AnyFlatSpec with Matchers:

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
  )

  private val temporalSchema = Vector(
    ColumnField("day", ColumnKind.Date),
    ColumnField("moment", ColumnKind.Timestamp),
  )

  private def stream(text: String): ByteArrayInputStream =
    new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8))

  private def expectUser(thrown: IllegalArgumentException, message: String): Unit =
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage shouldBe message

  private def read(text: String, table: Vector[ColumnField] = schema): Unit =
    NdjsonReader.read(stream(text), table)

  "the NDJSON reader options" should "refuse a non-positive partition count as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      NdjsonReader.readPartitioned(stream("{}\n"), schema, 0, None)
    expectUser(thrown, "requirement failed: numPartitions 0 must be positive")
  }

  it should "refuse a non-positive chunk size as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      NdjsonReader.batches(stream("{}\n"), schema, 0, None)
    expectUser(thrown, "requirement failed: chunkRows 0 must be positive")
  }

  it should "refuse an empty schema as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy read("{}\n", Vector.empty)
    expectUser(thrown, "requirement failed: a schema needs at least one column")
  }

  it should "refuse duplicate schema names as a user failure" in {
    val duplicate =
      Vector(ColumnField("id", ColumnKind.Int32), ColumnField("id", ColumnKind.Int64))
    val thrown = the[IllegalArgumentException] thrownBy read("{}\n", duplicate)
    expectUser(thrown, "requirement failed: schema column names must be unique")
  }

  "the NDJSON parser" should "refuse a line that is not a JSON object as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy read("[1,2]\n")
    expectUser(thrown, "line 1: a record must be one JSON object")
  }

  it should "refuse trailing text after the JSON object as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy read("{\"id\":1} x\n")
    expectUser(thrown, "line 1: trailing text after the JSON object")
  }

  it should "refuse a string for an int column as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy read("{\"id\":\"x\"}\n")
    expectUser(thrown, "line 1: column 'id' is Int32, found a string")
  }

  it should "refuse a nested value under a projected key as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy read("{\"id\":{\"a\":1}}\n")
    expectUser(thrown, "line 1: column 'id' is nested JSON, which Scarlet does not read")
  }

  it should "rewrap a number error with the line and column, keeping the cause" in {
    val thrown = the[IllegalArgumentException] thrownBy read("{\"id\":99999999999}\n")
    expectUser(thrown, "line 1, column 'id': 99999999999: outside the Int32 range")
    thrown.getCause shouldBe an[IllegalArgumentException]
    thrown.getCause.getMessage shouldBe "outside the Int32 range"
  }

  it should "rewrap a malformed date string with the line and column, keeping the cause" in {
    val thrown = the[IllegalArgumentException] thrownBy
      read("{\"day\":\"nope\"}\n", temporalSchema)
    expectUser(thrown, "line 1, column 'day': 'nope': not a DATE, expected YYYY-MM-DD")
    thrown.getCause shouldBe an[IllegalArgumentException]
    thrown.getCause.getMessage shouldBe "not a DATE, expected YYYY-MM-DD"
  }

  "the JDBC source" should "refuse a non-positive chunk size as a user failure and close" in {
    val stub = new JdbcTestSupport.Stub(
      Array(new JdbcTestSupport.Column("id", Types.INTEGER, "INTEGER")),
      Array.empty,
    )
    val thrown = the[IllegalArgumentException] thrownBy Jdbc.source(stub.resultSet(), 0)
    expectUser(thrown, "requirement failed: chunkRows 0 must be positive")
    stub.closes shouldBe 1
  }

  "the CSV writer" should "refuse a delimiter that quoting cannot disambiguate" in {
    val table = DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array(1))), 1)
    val thrown = the[IllegalArgumentException] thrownBy
      CsvWriter.write(table, new ByteArrayOutputStream(), '"', includeHeader = false)
    expectUser(thrown, "requirement failed: delimiter '\"' cannot be a quote, CR, or LF")
  }

  it should "refuse a non-ASCII delimiter" in {
    val table = DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array(1))), 1)
    val thrown = the[IllegalArgumentException] thrownBy
      CsvWriter.write(table, new ByteArrayOutputStream(), 'é', includeHeader = false)
    expectUser(thrown, "requirement failed: delimiter 'é' must be a single ASCII character")
  }

  it should "refuse a non-finite Float64 as a user failure" in {
    val table = DatasetPlans.ofColumns(Vector(WideInput.doubles("d", Array(Double.NaN))), 1)
    val thrown = the[IllegalArgumentException] thrownBy
      CsvWriter.write(table, new ByteArrayOutputStream(), ',', includeHeader = false)
    expectUser(thrown, "row 1, column 1: a Float64 value of NaN has no CSV form")
  }

  it should "refuse a date whose year has no text form, keeping the cause" in {
    val day = LocalDate.of(10000, 1, 1).toEpochDay.toInt
    val table = DatasetPlans.ofColumns(Vector(WideInput.dates("day", Array(day))), 1)
    val thrown = the[IllegalArgumentException] thrownBy
      CsvWriter.write(table, new ByteArrayOutputStream(), ',', includeHeader = false)
    expectUser(
      thrown,
      "row 1, column 1: a Date value has no CSV form: the year 10000 is outside the writable range 0001..9999",
    )
    thrown.getCause shouldBe an[IllegalArgumentException]
    thrown.getCause.getMessage shouldBe
      "the year 10000 is outside the writable range 0001..9999"
  }

  "the NDJSON writer" should "refuse a non-finite Float64 as a user failure" in {
    val table =
      DatasetPlans.ofColumns(Vector(WideInput.doubles("d", Array(Double.PositiveInfinity))), 1)
    val thrown = the[IllegalArgumentException] thrownBy
      NdjsonWriter.write(table, new ByteArrayOutputStream())
    expectUser(thrown, "row 1, column 1: a Float64 value of Infinity has no JSON form")
  }
