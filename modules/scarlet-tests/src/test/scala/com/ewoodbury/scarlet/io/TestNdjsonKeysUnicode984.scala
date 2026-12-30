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
 * DuckDB differential for NDJSON keys, escapes, and Unicode, read through the existing
 * [[NdjsonReader]] entry points. Expected rows are DuckDB's `read_ndjson` results on the same
 * inputs (DuckDB 2.0.1.0): missing keys and explicit nulls are the same, reordered keys keep their
 * values, duplicate keys are an error, escaped key names and `\uXXXX` values (including surrogate
 * pairs) decode, CRLF and a final line without newline are fine. 934 pinned malformed-field
 * errors; those cases are not repeated here.
 */
class TestNdjsonKeysUnicode984 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
  )

  private def read(
      text: String,
      table: Vector[ColumnField] = schema,
      projection: Option[Vector[String]] = None,
  ): Dataset[Row] =
    NdjsonReader.read(
      new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)),
      table,
      projection,
    )

  "missing keys and explicit nulls" should "both read as null" in {
    val text =
      """{"id":1,"name":"a"}
        |{"id":2,"name":null}
        |{"name":"c"}
        |""".stripMargin
    IoTestSupport.cellsOf(read(text)) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Utf8("a")),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Null, Cell.Utf8("c")),
    )
  }

  "reordered keys" should "keep each value with its key" in {
    val text =
      """{"name":"x","id":1}
        |{"id":2,"name":"y"}
        |""".stripMargin
    IoTestSupport.cellsOf(read(text)) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Utf8("x")),
      Vector(Cell.Int32(2), Cell.Utf8("y")),
    )
  }

  "duplicate keys" should "be refused by name" in {
    val thrown = the[IllegalArgumentException] thrownBy read(
      "{\"name\":\"x\",\"id\":1,\"id\":2}\n{\"id\":3,\"name\":\"y\"}\n",
    )
    thrown.getMessage should include("duplicate key 'id'")
  }

  "duplicate keys with a null first" should "be refused by name" in {
    val thrown = the[IllegalArgumentException] thrownBy read(
      "{\"id\":null,\"id\":7,\"name\":\"n\"}\n",
    )
    thrown.getMessage should include("duplicate key 'id'")
  }

  "escaped key names" should "match the schema after decoding" in {
    IoTestSupport.cellsOf(read("{\"na\\u006de\":\"x\"}\n")) shouldBe Vector(
      Vector(Cell.Null, Cell.Utf8("x")),
    )
    IoTestSupport.cellsOf(read("{\"i\\u0064\":5,\"name\":\"k\"}\n")) shouldBe Vector(
      Vector(Cell.Int32(5), Cell.Utf8("k")),
    )
  }

  "unicode escapes" should "decode surrogate pairs and plain escapes in values" in {
    IoTestSupport.cellsOf(read("{\"name\":\"\\ud83d\\ude00 \\u00e9 \\u4e2d\"}\n")) shouldBe Vector(
      Vector(Cell.Null, Cell.Utf8("😀 é 中")),
    )
  }

  "control-character escapes" should "decode to the control characters" in {
    IoTestSupport.cellsOf(read("{\"name\":\"a\\nb\\tc\\rd\\be\\ff\\\\g\\/h\\u0001i\"}\n")) shouldBe
      Vector(Vector(Cell.Null, Cell.Utf8("a\nb\tc\rd\be\ff\\g/h\u0001i")))
  }

  "an empty string" should "stay an empty string, not null" in {
    IoTestSupport.cellsOf(read("{\"id\":1,\"name\":\"\"}\n")) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Utf8("")),
    )
  }

  "CRLF endings" should "read the same as LF endings" in {
    IoTestSupport.cellsOf(
      read("{\"id\":1,\"name\":\"a\"}\r\n{\"id\":2,\"name\":\"z\"}\r\n"),
    ) shouldBe
      Vector(
        Vector(Cell.Int32(1), Cell.Utf8("a")),
        Vector(Cell.Int32(2), Cell.Utf8("z")),
      )
  }

  "a final line without newline" should "read the same as one with" in {
    IoTestSupport.cellsOf(read("{\"id\":1,\"name\":\"a\"}\n{\"id\":2,\"name\":\"z\"}")) shouldBe
      Vector(
        Vector(Cell.Int32(1), Cell.Utf8("a")),
        Vector(Cell.Int32(2), Cell.Utf8("z")),
      )
  }

  "a record crossing chunk boundaries" should "read intact through batches and read" in {
    val long = "x" * 5000
    val text = s"""{"id":9,"name":"$long"}
""".stripMargin
    val chunks = NdjsonReader.batches(
      new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)),
      schema,
      1,
      None,
    )
    chunks.hasNext shouldBe true
    val chunk = chunks.next()
    chunk.size shouldBe schema.size
    chunks.hasNext shouldBe false
    IoTestSupport.cellsOf(read(text)) shouldBe Vector(Vector(Cell.Int32(9), Cell.Utf8(long)))
  }

  "a projection" should "match an escaped key name" in {
    val text = "{\"na\\u006de\":\"ada\",\"id\":1}\n"
    IoTestSupport.cellsOf(read(text, projection = Some(Vector("name")))) shouldBe Vector(
      Vector(Cell.Utf8("ada")),
    )
  }

  "a record with every key missing" should "read as all nulls" in {
    IoTestSupport.cellsOf(read("{}\n")) shouldBe Vector(Vector(Cell.Null, Cell.Null))
  }
