package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, InputStream}
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Pins the NDJSON reader: one object per line, missing keys and JSON nulls as nulls, the strict
 * number grammar, string escapes including `\uXXXX` and surrogate pairs, nested values refused
 * under a projected key, projection order, Unicode, and the batch iterator's chunking and resource
 * hygiene.
 */
class TestNdjsonReader extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("score", ColumnKind.Float64),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("active", ColumnKind.Bool),
  )

  private val basic =
    """{"id":1,"score":1.5,"name":"ada","active":true}
      |{"id":2,"score":2.5,"name":"bob","active":false}
      |""".stripMargin

  "a basic read" should "map one object per line to one row" in {
    cellsOf(read(basic, schema)) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Float64(1.5), Cell.Utf8("ada"), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Float64(2.5), Cell.Utf8("bob"), Cell.Bool(false)),
    )
  }

  it should "read a missing key and a JSON null as null, in any order" in {
    val text =
      """{"name":"ada"}
        |{"score":null,"id":3,"active":false,"name":"carol","extra":99}
        |{"id":4}
        |""".stripMargin
    cellsOf(read(text, schema)) shouldBe Vector(
      Vector(Cell.Null, Cell.Null, Cell.Utf8("ada"), Cell.Null),
      Vector(Cell.Int32(3), Cell.Null, Cell.Utf8("carol"), Cell.Bool(false)),
      Vector(Cell.Int32(4), Cell.Null, Cell.Null, Cell.Null),
    )
  }

  it should "skip blank lines and keep key order out of the result" in {
    val text =
      """
        |{"active":true,"name":"ada","id":1,"score":1.5}
        |
        |   {"id":2,"score":2.5,"name":"bob","active":false}
        |""".stripMargin
    cellsOf(read(text, schema)) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Float64(1.5), Cell.Utf8("ada"), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Float64(2.5), Cell.Utf8("bob"), Cell.Bool(false)),
    )
  }

  it should "read an empty file as an empty collection" in {
    cellsOf(read("", schema)) shouldBe Vector.empty[Vector[Cell]]
  }

  it should "parse nulls and every kind, including decimals" in {
    val wide = Vector(
      ColumnField("a", ColumnKind.Int32),
      ColumnField("b", ColumnKind.Int64),
      ColumnField("c", ColumnKind.Float64),
      ColumnField("d", ColumnKind.Float32),
      ColumnField("e", ColumnKind.Bool),
      ColumnField("f", ColumnKind.Utf8),
      ColumnField("g", ColumnKind.Decimal(6, 2)),
    )
    val text =
      """{"a":1,"b":2,"c":3.5,"d":4.5,"e":true,"f":"hello","g":12.34}
        |{"a":null,"b":null,"c":null,"d":null,"e":null,"f":null,"g":null}
        |""".stripMargin
    cellsOf(read(text, wide)) shouldBe Vector(
      Vector(
        Cell.Int32(1),
        Cell.Int64(2L),
        Cell.Float64(3.5),
        Cell.Float32(4.5f),
        Cell.Bool(true),
        Cell.Utf8("hello"),
        Cell.Decimal(6, 2, 1234L),
      ),
      Vector.fill(7)(Cell.Null),
    )
  }

  it should "unquote strings with short escapes, unicode escapes, and a surrogate pair" in {
    val wide = Vector(ColumnField("s", ColumnKind.Utf8))
    // The JSON text holds literal escape sequences, so the parser does the unescaping.
    val text =
      "{\"s\":\"a\\\"b\\\\c\\/d\\ne\\rf\\tg\"}\n" +
        "{\"s\":\"h\\u00e9llo\"}\n" +
        "{\"s\":\"\\u0041\\u00e9\"}\n" +
        "{\"s\":\"\\uD83D\\uDE00\"}\n"
    cellsOf(read(text, wide)) shouldBe Vector(
      Vector(Cell.Utf8("a\"b\\c/d\ne\rf\tg")),
      Vector(Cell.Utf8("héllo")),
      Vector(Cell.Utf8("Aé")),
      Vector(Cell.Utf8("\uD83D\uDE00")),
    )
  }

  it should "accept exponents and reject loose number shapes" in {
    val doubles = Vector(ColumnField("d", ColumnKind.Float64))
    cellsOf(read("{\"d\":1e3}\n{\"d\":-2.5E-2}\n", doubles)) shouldBe Vector(
      Vector(Cell.Float64(1000.0)),
      Vector(Cell.Float64(-0.025)),
    )
    val loose = the[IllegalArgumentException] thrownBy read("{\"d\":01}\n", doubles)
    loose.getMessage should include("line 1")
    loose.getMessage should include("not a JSON number")
    val plus = the[IllegalArgumentException] thrownBy read("{\"d\":+1}\n", doubles)
    plus.getMessage should include("unexpected value '+' for key 'd'")
  }

  it should "refuse a nested value under a projected key, but skip it elsewhere" in {
    val nested = the[IllegalArgumentException] thrownBy read("{\"id\":{\"a\":1}}\n", schema)
    nested.getMessage shouldBe "line 1: column 'id' is nested JSON, which Scarlet does not read"
    val array = the[IllegalArgumentException] thrownBy read("{\"id\":[1,2]}\n", schema)
    array.getMessage should include("nested JSON")
    val skipped = read("{\"id\":1,\"obj\":{\"deep\":{\"x\":[1,2]}},\"name\":\"ada\"}\n", schema)
    cellsOf(skipped).headOption shouldBe Some(
      Vector(Cell.Int32(1), Cell.Null, Cell.Utf8("ada"), Cell.Null),
    )
  }

  it should "refuse a scalar of the wrong kind with the line and the column" in {
    val wrong = the[IllegalArgumentException] thrownBy read("{\"id\":\"x\"}\n", schema)
    wrong.getMessage shouldBe "line 1: column 'id' is Int32, found a string"
    val boolIntoNumber = the[IllegalArgumentException] thrownBy read("{\"score\":true}\n", schema)
    boolIntoNumber.getMessage should include("column 'score' is Float64, found a boolean")
  }

  it should "refuse malformed structure with the line number" in {
    val notObject = the[IllegalArgumentException] thrownBy read("[1,2]\n", schema)
    notObject.getMessage shouldBe "line 1: a record must be one JSON object"
    val trailing = the[IllegalArgumentException] thrownBy read("{\"id\":1} x\n", schema)
    trailing.getMessage should include("trailing text after the JSON object")
    val missingColon = the[IllegalArgumentException] thrownBy read("{\"id\" 1}\n", schema)
    missingColon.getMessage should include("expected ':' after key 'id'")
    val badEscape = the[IllegalArgumentException] thrownBy read("{\"name\":\"a\\qb\"}\n", schema)
    badEscape.getMessage should include("invalid escape")
    val badUnicode =
      the[IllegalArgumentException] thrownBy read("{\"name\":\"\\u00ZZ\"}\n", schema)
    badUnicode.getMessage should include("invalid unicode escape")
    val control = the[IllegalArgumentException] thrownBy read("{\"name\":\"a\u0001b\"}\n", schema)
    control.getMessage should include("control character")
    val duplicate = the[IllegalArgumentException] thrownBy read("{\"id\":1,\"id\":2}\n", schema)
    duplicate.getMessage should include("duplicate key 'id'")
    val trailingComma = the[IllegalArgumentException] thrownBy read("{\"id\":1,}\n", schema)
    trailingComma.getMessage should include("trailing comma")
  }

  it should "project the selected columns in their own order" in {
    val projected = read(basic, schema, projection = Some(Vector("name", "id")))
    projected.collect().map(_.fields.map(_.name)).toVector shouldBe
      Vector.fill(2)(Vector("name", "id"))
    cellsOf(projected) shouldBe Vector(
      Vector(Cell.Utf8("ada"), Cell.Int32(1)),
      Vector(Cell.Utf8("bob"), Cell.Int32(2)),
    )
    val unknown = the[IllegalArgumentException] thrownBy
      read(basic, schema, projection = Some(Vector("nope")))
    unknown.getMessage should include("projection column 'nope' is not in the schema")
  }

  it should "split into contiguous partitions in order" in {
    val rows = (1 to 10).map(i => s"""{"id":$i,"score":$i.5,"name":"n$i","active":true}""")
    val text = rows.mkString("\n") + "\n"
    val collection = read(text, schema, numPartitions = 3)
    collection.plan match
      case com.ewoodbury.scarlet.core.internal.Plan.Source(partitions, _) =>
        partitions.size shouldBe 3
      case other => throw new AssertionError(s"expected a source plan, got $other")
    cellsOf(collection).map(row => row.headOption) shouldBe
      (1 to 10).map(i => Option(Cell.Int32(i))).toVector
  }

  it should "read a file larger than one buffer of lines" in {
    val rows =
      (1 to 5000).map(i => s"""{"id":$i,"score":$i.5,"name":"name-$i","active":${i % 2 == 0}}""")
    val text = rows.mkString("\n") + "\n"
    val rows2 = cellsOf(read(text, schema))
    rows2.size shouldBe 5000
    rows2.headOption.flatMap(_.headOption) shouldBe Some(Cell.Int32(1))
    rows2.lastOption.flatMap(_.headOption) shouldBe Some(Cell.Int32(5000))
  }

  "the batch iterator" should "chunk by record and close at the end of the stream" in {
    val stream = tracking(basic)
    val iterator = NdjsonReader.batches(stream, schema, 1, None)
    val chunks = Vector(iterator.next(), iterator.next())
    chunks.map(_.size) shouldBe Vector(4, 4)
    iterator.hasNext shouldBe false
    iterator.hasNext shouldBe false
    stream.closes.get() shouldBe 1
  }

  it should "close the stream when a line fails to parse" in {
    val stream = tracking("{\"id\":1}\n{\"id\":\"x\"}\n")
    val iterator = NdjsonReader.batches(stream, schema, 1, None)
    iterator.next()
    val thrown = the[IllegalArgumentException] thrownBy iterator.next()
    thrown.getMessage should include("line 2")
    stream.closes.get() shouldBe 1
  }

  it should "refuse reads after close and read an empty file as no chunks" in {
    val closed = NdjsonReader.batches(tracking(""), schema, 1, None)
    closed.close()
    the[IllegalStateException] thrownBy closed.hasNext
    val stream = tracking("")
    val empty = NdjsonReader.batches(stream, schema, 4, None)
    empty.hasNext shouldBe false
    stream.closes.get() shouldBe 1
  }

  "the reader" should "close the stream when the read fails" in {
    val stream = tracking("{\"id\":\"x\"}\n")
    the[IllegalArgumentException] thrownBy NdjsonReader.read(stream, schema, None)
    stream.closes.get() shouldBe 1
  }

  it should "close the stream when the arguments are refused before the read starts" in {
    val stream = tracking("{\"id\":1}\n")
    the[IllegalArgumentException] thrownBy NdjsonReader.read(
      stream,
      schema,
      Some(Vector("missing")),
    )
    stream.closes.get() shouldBe 1
  }

  it should "refuse a decimal whose digits overflow the unscaled Long" in {
    val decimals = Vector(ColumnField("d", ColumnKind.Decimal(18, 2)))
    val thrown =
      the[IllegalArgumentException] thrownBy read("{\"d\":184467440737095516.17}\n", decimals)
    thrown.getMessage should include("does not fit precision 18")
  }

  it should "report a numeric conversion failure with the line and the column" in {
    val text = "{\"id\":1}\n{\"id\":2}\n{\"id\":2147483648}\n"
    val thrown = the[IllegalArgumentException] thrownBy read(text, schema)
    thrown.getMessage shouldBe "line 3, column 'id': 2147483648: outside the Int32 range"
  }

  it should "report Int64 overflow and too many digits with the line and the column" in {
    val longs = Vector(ColumnField("big", ColumnKind.Int64))
    val overflow = the[IllegalArgumentException] thrownBy
      read("{\"big\":9223372036854775808}\n", longs)
    overflow.getMessage shouldBe "line 1, column 'big': 9223372036854775808: outside the Int64 range"
    val digits = the[IllegalArgumentException] thrownBy
      read("{\"big\":12345678901234567890}\n", longs)
    digits.getMessage shouldBe "line 1, column 'big': 12345678901234567890: too many digits"
  }

  it should "report a decimal precision failure with the line and the column" in {
    val decimals = Vector(ColumnField("d", ColumnKind.Decimal(6, 2)))
    val thrown = the[IllegalArgumentException] thrownBy read("{\"d\":123456.78}\n", decimals)
    thrown.getMessage shouldBe "line 1, column 'd': 123456.78: does not fit precision 6"
  }

  it should "strip one leading UTF-8 BOM for read and batches, and keep a BOM elsewhere as data" in {
    val bytes = Array[Byte](0xef.toByte, 0xbb.toByte, 0xbf.toByte) ++
      basic.getBytes(StandardCharsets.UTF_8)
    cellsOf(NdjsonReader.read(new ByteArrayInputStream(bytes), schema, None)) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Float64(1.5), Cell.Utf8("ada"), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Float64(2.5), Cell.Utf8("bob"), Cell.Bool(false)),
    )
    val iterator = NdjsonReader.batches(new ByteArrayInputStream(bytes), schema, 1, None)
    iterator.next().size shouldBe schema.size
    iterator.hasNext shouldBe true
    iterator.next().size shouldBe schema.size
    iterator.hasNext shouldBe false
    val bomOnly = Array[Byte](0xef.toByte, 0xbb.toByte, 0xbf.toByte)
    cellsOf(NdjsonReader.read(new ByteArrayInputStream(bomOnly), schema, None)) shouldBe
      Vector.empty[Vector[Cell]]
    NdjsonReader.batches(new ByteArrayInputStream(bomOnly), schema, 4, None).hasNext shouldBe false
    // A BOM elsewhere stays data: after the opening brace it is not a key, so the record fails.
    val embedded = the[IllegalArgumentException] thrownBy read("{\uFEFF\"id\":1}\n", schema)
    embedded.getMessage should include("line 1")
  }

  private def read(
      text: String,
      table: Vector[ColumnField],
      numPartitions: Int = 1,
      projection: Option[Vector[String]] = None,
  ): Dataset[Row] =
    val in = new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8))
    if numPartitions == 1 then NdjsonReader.read(in, table, projection)
    else NdjsonReader.readPartitioned(in, table, numPartitions, projection)

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  private def tracking(text: String): TrackingStream =
    TrackingStream(text.getBytes(StandardCharsets.UTF_8))

  private final class TrackingStream(bytes: Array[Byte]) extends InputStream:
    private val in = new ByteArrayInputStream(bytes)
    private val closed = AtomicInteger(0)
    def closes: AtomicInteger = closed
    def read(): Int = in.read()
    override def read(b: Array[Byte], off: Int, len: Int): Int = in.read(b, off, len)
    override def close(): Unit =
      closed.incrementAndGet()
      in.close()

end TestNdjsonReader
