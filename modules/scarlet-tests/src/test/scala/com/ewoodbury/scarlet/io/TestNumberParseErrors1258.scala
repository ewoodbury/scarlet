package com.ewoodbury.scarlet.io

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*

/**
 * Assignment 1258: malformed numbers in CSV and NDJSON cells reach the caller as
 * `ScarletUserFailure`, with the `NumberCodecs` message unchanged (and, through the CSV reader's
 * `FieldConverter` rewrap, with the bare codec message as the cause). Both failure types remain
 * `IllegalArgumentException`, so these assert the exact class, not just the message.
 */
class TestNumberParseErrors1258 extends AnyFlatSpec with Matchers:

  private val csvSchema: Vector[ColumnField] = Vector(
    ColumnField("i", ColumnKind.Int32),
    ColumnField("l", ColumnKind.Int64),
    ColumnField("dec", ColumnKind.Decimal(10, 2)),
    ColumnField("d", ColumnKind.Float64),
  )

  private val ndjsonSchema: Vector[ColumnField] = Vector(
    ColumnField("i", ColumnKind.Int32),
    ColumnField("l", ColumnKind.Int64),
    ColumnField("dec", ColumnKind.Decimal(10, 2)),
  )

  private def readCsv(text: String): Dataset[Row] =
    CsvReader.read(new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)), csvSchema)

  private def readNdjson(text: String): Dataset[Row] =
    NdjsonReader.read(
      new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)),
      ndjsonSchema,
    )

  private def expectUser(read: => Dataset[Row], message: String): IllegalArgumentException =
    val failure = intercept[IllegalArgumentException] { IoTestSupport.cellsOf(read) }
    failure.getClass shouldBe classOf[ScarletUserFailure]
    failure.getMessage should include(message)
    failure

  private val header = "i,l,dec,d\n"

  "CSV Int32 overflow" should "refuse as a user failure" in {
    expectUser(readCsv(header + "2147483648,2,1.25,3.5\n"), "outside the Int32 range")
  }

  "CSV Int64 overflow" should "refuse as a user failure" in {
    expectUser(readCsv(header + "1,9223372036854775808,1.25,3.5\n"), "outside the Int64 range")
  }

  "CSV Int64 negative overflow" should "refuse as a user failure" in {
    expectUser(readCsv(header + "1,-9223372036854775809,1.25,3.5\n"), "outside the Int64 range")
  }

  "CSV Int32 below the range" should "refuse as a user failure" in {
    expectUser(readCsv(header + "-2147483649,2,1.25,3.5\n"), "outside the Int32 range")
  }

  "CSV integer with too many digits" should "refuse as a user failure" in {
    expectUser(readCsv(header + "12345678901234567890,2,1.25,3.5\n"), "too many digits")
  }

  "CSV non-digit integer" should "refuse as a user failure keeping the codec cause" in {
    val failure = expectUser(readCsv(header + "abc,2,1.25,3.5\n"), "not a decimal digit")
    failure.getCause.getClass shouldBe classOf[ScarletUserFailure]
    failure.getCause.getMessage shouldBe "not a decimal digit"
  }

  "CSV lone minus sign" should "refuse as a user failure" in {
    expectUser(readCsv(header + "-,2,1.25,3.5\n"), "no digits")
  }

  "CSV decimal with too many fractional digits" should "refuse as a user failure" in {
    expectUser(readCsv(header + "1,2,1.234,3.5\n"), "more than 2 fractional digits")
  }

  "CSV decimal without integer digits" should "refuse as a user failure" in {
    expectUser(readCsv(header + "1,2,abc,3.5\n"), "no integer digits")
  }

  "CSV decimal with trailing text" should "refuse as a user failure" in {
    expectUser(readCsv(header + "1,2,1.5x,3.5\n"), "trailing text")
  }

  "CSV decimal above its precision" should "refuse as a user failure" in {
    expectUser(readCsv(header + "1,2,9999999999.99,3.5\n"), "does not fit precision 10")
  }

  "CSV double that is not a number shape" should "refuse as a user failure" in {
    expectUser(readCsv(header + "1,2,1.25,NaN\n"), "not a number")
  }

  "NDJSON Int32 overflow" should "refuse as a user failure keeping the codec cause" in {
    val failure = expectUser(
      readNdjson("{\"i\":2147483648,\"l\":2,\"dec\":1.25}\n"),
      "outside the Int32 range",
    )
    failure.getCause.getClass shouldBe classOf[ScarletUserFailure]
    failure.getCause.getMessage shouldBe "outside the Int32 range"
  }

  "NDJSON Int64 overflow" should "refuse as a user failure" in {
    expectUser(
      readNdjson("{\"i\":1,\"l\":9223372036854775808,\"dec\":1.25}\n"),
      "outside the Int64 range",
    )
  }

  "NDJSON integer with a fraction" should "refuse as a user failure" in {
    expectUser(readNdjson("{\"i\":1.0,\"l\":2,\"dec\":1.25}\n"), "not a decimal digit")
  }

  "NDJSON decimal with too many fractional digits" should "refuse as a user failure" in {
    expectUser(readNdjson("{\"i\":1,\"l\":2,\"dec\":1.234}\n"), "more than 2 fractional digits")
  }

  "NDJSON decimal above its precision" should "refuse as a user failure" in {
    expectUser(
      readNdjson("{\"i\":1,\"l\":2,\"dec\":9999999999.99}\n"),
      "does not fit precision 10",
    )
  }

end TestNumberParseErrors1258
