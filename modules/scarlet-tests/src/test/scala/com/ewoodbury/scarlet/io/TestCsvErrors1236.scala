package com.ewoodbury.scarlet.io

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, ScarletUserFailure}

/**
 * Assignment 1236: the user-facing errors of `CsvReader` and `CsvScanner` reach the caller as
 * `ScarletUserFailure`, with the messages unchanged (including the `requirement failed: ` prefix
 * that `require` used to add). Every case goes through a public entry point and asserts the exact
 * class with `getClass`, not just the `IllegalArgumentException` superclass.
 */
class TestCsvErrors1236 extends AnyFlatSpec with Matchers:

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("score", ColumnKind.Float64),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("active", ColumnKind.Bool),
  )

  private val basic =
    """id,score,name,active
      |1,1.5,ada,true
      |2,,bob,false
      |""".stripMargin

  private def stream(text: String): ByteArrayInputStream =
    new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8))

  private def read(text: String): Unit =
    CsvReader.read(stream(text), schema, ',', hasHeader = true, None)

  private def expectUser(thrown: IllegalArgumentException, message: String): Unit =
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage shouldBe message

  "the reader options" should "refuse a non-positive partition count as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      CsvReader.readPartitioned(stream(basic), schema, 0, ',', hasHeader = true, None)
    expectUser(thrown, "requirement failed: numPartitions 0 must be positive")
  }

  it should "refuse a non-positive chunk size as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      CsvReader.batches(stream(basic), schema, 0, ',', hasHeader = true, None)
    expectUser(thrown, "requirement failed: chunkRows 0 must be positive")
  }

  it should "refuse a non-positive inference sample as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy CsvReader.infer(stream(basic), ',', 0)
    expectUser(thrown, "requirement failed: sampleRows 0 must be positive")
  }

  "infer" should "refuse duplicate header names as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      CsvReader.infer(stream("id,id\n1,2\n"), ',', 1000)
    expectUser(
      thrown,
      "requirement failed: the header record has duplicate column names",
    )
  }

  it should "refuse a file with no header record as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      CsvReader.infer(stream(""), ',', 1000)
    expectUser(thrown, "the file has no header record to infer from")
  }

  it should "refuse a data record wider than the header as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      CsvReader.infer(stream("id,name\n1,ada,extra\n"), ',', 1000)
    expectUser(thrown, "a data record has 3 fields, the header has 2")
  }

  it should "still infer a well-formed file" in {
    CsvReader.infer(stream(basic), ',', 1000) shouldBe Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("score", ColumnKind.Float64),
      ColumnField("name", ColumnKind.Utf8),
      ColumnField("active", ColumnKind.Bool),
    )
  }

  "the header check" should "refuse a header with the wrong field count as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy read("id,score\n1,1.5\n")
    expectUser(thrown, "line 1: header has 2 fields, the schema has 4")
  }

  it should "refuse a header name that differs from the schema as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      read("id,score,label,active\n1,1.5,ada,true\n")
    expectUser(thrown, "line 1: header name 3 is 'label', the schema expects 'name'")
  }

  "the scanner" should "refuse a record with fewer fields than the schema as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      read("id,score,name,active\n1,1.5,ada,true\n2,2.5\n")
    expectUser(thrown, "line 3: record has 2 fields, the schema has 4")
  }

  it should "refuse a record wider than the schema as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      read("id,score,name,active\n1,1.5,ada,true,extra\n")
    expectUser(thrown, "line 2: record has more than 4 fields")
  }

  it should "refuse an unterminated quoted field as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      read("id,score,name,active\n1,1.5,\"ada,true\n")
    expectUser(thrown, "line 2: unterminated quoted field")
  }

  it should "refuse text after a closing quote as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy
      read("id,score,name,active\n1,1.5,\"ada\"xx,true\n")
    expectUser(thrown, "line 2: unexpected text after the closing quote")
  }
