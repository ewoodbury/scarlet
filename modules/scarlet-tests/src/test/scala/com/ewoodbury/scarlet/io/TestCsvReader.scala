package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, InputStream}
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.Plan
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Pins the CSV reader: quoting and line endings, nulls in every kind, malformed-input messages
 * with the record and the column, projection, inference, Unicode, a file larger than the parse
 * buffer, and the batch iterator's chunking and resource hygiene. The small-buffer variants force
 * many refills, including inside a quoted field.
 */
class TestCsvReader extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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
    """id,score,name,active
      |1,1.5,ada,true
      |2,,bob,false
      |""".stripMargin

  "a basic read" should "map every kind and an empty field to null" in {
    cellsOf(read(basic, schema)) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Float64(1.5), Cell.Utf8("ada"), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Utf8("bob"), Cell.Bool(false)),
    )
  }

  it should "honor CRLF and quoted newlines" in {
    val text =
      "id,score,name,active\r\n" +
        "1,1.5,\"ada,x\",true\r\n" +
        "2,2.5,\"line1\nline2\",false"
    cellsOf(read(text, schema)) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Float64(1.5), Cell.Utf8("ada,x"), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Float64(2.5), Cell.Utf8("line1\nline2"), Cell.Bool(false)),
    )
  }

  it should "read doubled quotes inside a quoted field" in {
    val text = "id,score,name,active\n1,1.5,\"say \"\"hi\"\"\",true\n"
    cellsOf(read(text, schema)).headOption shouldBe Some(
      Vector(Cell.Int32(1), Cell.Float64(1.5), Cell.Utf8("say \"hi\""), Cell.Bool(true)),
    )
  }

  it should "reject text after a closing quote instead of concatenating it" in {
    val thrown = the[IllegalArgumentException] thrownBy
      read("id,score,name,active\n1,1.5,\"ada\"xx,true\n", schema)
    thrown.getMessage should include("line 2")
    thrown.getMessage should include("unexpected text after the closing quote")
  }

  it should "reject whitespace after a closing quote" in {
    val thrown = the[IllegalArgumentException] thrownBy
      read("id,score,name,active\n1,1.5,\"ada\" ,true\n", schema)
    thrown.getMessage should include("unexpected text after the closing quote")
  }

  it should "keep a delimiter, CR, LF, or end of input valid after a closing quote" in {
    cellsOf(read("id,score,name,active\n1,1.5,\"ada\",true\n", schema)).size shouldBe 1
    cellsOf(
      read("id,score,name,active\n1,1.5,ada,\"true\"\r\n2,2.5,bob,\"false\"\n", schema),
    ).size shouldBe 2
    cellsOf(read("id,score,name,active\n1,1.5,ada,\"true\"", schema)).size shouldBe 1
  }

  it should "read an empty file and a header-only file as empty collections" in {
    cellsOf(read("", schema)) shouldBe Vector.empty[Vector[Cell]]
    cellsOf(read("id,score,name,active\n", schema)) shouldBe Vector.empty[Vector[Cell]]
  }

  it should "skip blank records and read a record without a trailing newline" in {
    val text = "id,score,name,active\n\n1,1.5,ada,true\n"
    cellsOf(read(text, schema)).size shouldBe 1
    cellsOf(read("id,score,name,active\n2,2.5,bob,false", schema)).size shouldBe 1
  }

  it should "drop a UTF-8 byte order mark" in {
    val bytes = Array[Byte](0xef.toByte, 0xbb.toByte, 0xbf.toByte) ++
      basic.getBytes(StandardCharsets.UTF_8)
    cellsOf(readBytes(bytes, schema)).size shouldBe 2
  }

  it should "parse nulls in every kind" in {
    val wide = Vector(
      ColumnField("a", ColumnKind.Int32),
      ColumnField("b", ColumnKind.Int64),
      ColumnField("c", ColumnKind.Float64),
      ColumnField("d", ColumnKind.Float32),
      ColumnField("e", ColumnKind.Bool),
      ColumnField("f", ColumnKind.Utf8),
      ColumnField("g", ColumnKind.Decimal(6, 2)),
    )
    val text = "a,b,c,d,e,f,g\n1,2,3.5,4.5,true,hello,12.34\n,,,,,,\n"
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

  it should "read decimals with signs, padding, and full precision" in {
    val decimals = Vector(ColumnField("d", ColumnKind.Decimal(18, 2)))
    val text = "d\n12.34\n-0.5\n0.00\n99999999999999.99\n"
    cellsOf(read(text, decimals)) shouldBe Vector(
      Vector(Cell.Decimal(18, 2, 1234L)),
      Vector(Cell.Decimal(18, 2, -50L)),
      Vector(Cell.Decimal(18, 2, 0L)),
      Vector(Cell.Decimal(18, 2, 9999999999999999L)),
    )
  }

  it should "refuse a decimal whose digits overflow the unscaled Long" in {
    val decimals = Vector(ColumnField("d", ColumnKind.Decimal(18, 2)))
    val thrown =
      the[IllegalArgumentException] thrownBy read("d\n184467440737095516.17\n", decimals)
    thrown.getMessage should include("line 2, column d")
    thrown.getMessage should include("does not fit precision 18")
  }

  it should "refuse a decimal with more fractional digits than the scale" in {
    val decimals = Vector(ColumnField("d", ColumnKind.Decimal(6, 2)))
    val thrown = the[IllegalArgumentException] thrownBy read("d\n1.234\n", decimals)
    thrown.getMessage should include("line 2")
    thrown.getMessage should include("column d")
  }

  it should "project the selected columns in their own order" in {
    val projected = read(basic, schema, projection = Some(Vector("name", "id")))
    projected.collect().map(_.fields.map(_.name)).toVector shouldBe
      Vector.fill(2)(Vector("name", "id"))
    cellsOf(projected) shouldBe Vector(
      Vector(Cell.Utf8("ada"), Cell.Int32(1)),
      Vector(Cell.Utf8("bob"), Cell.Int32(2)),
    )
  }

  it should "refuse an unknown or duplicate projection column" in {
    val unknown = the[IllegalArgumentException] thrownBy
      read(basic, schema, projection = Some(Vector("nope")))
    unknown.getMessage should include("projection column 'nope' is not in the schema")
    val duplicate = the[IllegalArgumentException] thrownBy
      read(basic, schema, projection = Some(Vector("id", "id")))
    duplicate.getMessage should include("projection names must be unique")
  }

  it should "read Unicode values" in {
    val text = "id,score,name,active\n1,1.5,\"ada é中\uD83D\uDE00\",true\n"
    cellsOf(read(text, schema)).headOption shouldBe
      Some(
        Vector(
          Cell.Int32(1),
          Cell.Float64(1.5),
          Cell.Utf8("ada é中\uD83D\uDE00"),
          Cell.Bool(true),
        ),
      )
  }

  it should "honor a custom delimiter and hasHeader = false" in {
    val tabbed = "id\tname\n1\tada\n"
    val tabSchema =
      Vector(ColumnField("id", ColumnKind.Int32), ColumnField("name", ColumnKind.Utf8))
    cellsOf(read(tabbed, tabSchema, delimiter = '\t')) shouldBe
      Vector(Vector(Cell.Int32(1), Cell.Utf8("ada")))
    val headerless = "1,1.5,ada,true\n"
    cellsOf(read(headerless, schema, hasHeader = false)).size shouldBe 1
  }

  it should "refuse a delimiter that quoting cannot disambiguate" in {
    val thrown = the[IllegalArgumentException] thrownBy read(basic, schema, delimiter = '"')
    thrown.getMessage should include("cannot be a quote, CR, or LF")
  }

  it should "refuse a header that does not match the schema" in {
    val thrown = the[IllegalArgumentException] thrownBy
      read("id,score,label,active\n1,1.5,ada,true\n", schema)
    thrown.getMessage should include("header name 3 is 'label', the schema expects 'name'")
    val width = the[IllegalArgumentException] thrownBy read("id,score\n1,1.5\n", schema)
    width.getMessage should include("header has 2 fields, the schema has 4")
  }

  it should "name the record and the column on a malformed value" in {
    val bad =
      the[IllegalArgumentException] thrownBy read("id,score,name,active\nx,1.5,ada,true\n", schema)
    bad.getMessage shouldBe "line 2, column id: 'x': not a decimal digit"
    val overflow = the[IllegalArgumentException] thrownBy
      read("id,score,name,active\n99999999999,1.5,ada,true\n", schema)
    overflow.getMessage should include("outside the Int32 range")
    val shape = the[IllegalArgumentException] thrownBy
      read("id,score,name,active\n1,1.2.3,ada,true\n", schema)
    shape.getMessage should include("line 2, column score")
  }

  it should "refuse a record wider than the schema and an unterminated quote" in {
    val wide = the[IllegalArgumentException] thrownBy
      read("id,score,name,active\n1,1.5,ada,true,extra\n", schema)
    wide.getMessage shouldBe "line 2: record has more than 4 fields"
    val unterminated = the[IllegalArgumentException] thrownBy
      read("id,score,name,active\n1,1.5,\"ada,true\n", schema)
    unterminated.getMessage should include("unterminated quoted field")
  }

  it should "split into contiguous partitions in order" in {
    val many = (1 to 10).map(i => s"$i,$i.5,name$i,true").mkString("\n") + "\n"
    val text = "id,score,name,active\n" + many
    val collection = read(text, schema, numPartitions = 3)
    collection.plan match
      case Plan.Source(partitions, _) => partitions.size shouldBe 3
      case other => throw new AssertionError(s"expected a source plan, got $other")
    cellsOf(collection).map(row => row.headOption) shouldBe
      (1 to 10).map(i => Option(Cell.Int32(i))).toVector
  }

  it should "read a file many times larger than a tiny parse buffer" in {
    val firstRow = "1,1.5,\"" + "x" * 500 + "\",true"
    val body = (2 to 5000).map(i => s"$i,$i.5,name$i,${if i % 2 == 0 then "true" else "false"}")
    val text = ("id,score,name,active\n" +: (firstRow +: body)).mkString("", "\n", "\n")
    val collection = CsvReader.readWithBuffer(
      new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)),
      schema,
      1,
      ',',
      hasHeader = true,
      projection = None,
      bufferBytes = 64,
    )
    val parsed = cellsOf(collection)
    parsed.size shouldBe 5000
    parsed.headOption shouldBe Some(
      Vector(
        Cell.Int32(1),
        Cell.Float64(1.5),
        Cell.Utf8("x" * 500),
        Cell.Bool(true),
      ),
    )
    parsed.lastOption.flatMap(_.headOption) shouldBe Some(Cell.Int32(5000))
  }

  "the batch iterator" should "chunk by record and close at the end of the stream" in {
    val stream = tracking(basic)
    val iterator = CsvReader.batches(stream, schema, 1, ',', hasHeader = true, None)
    val chunks = Vector(iterator.next(), iterator.next())
    chunks.map(_.size) shouldBe Vector(4, 4)
    iterator.hasNext shouldBe false
    iterator.hasNext shouldBe false
    stream.closes.get() shouldBe 1
    iterator.close()
    stream.closes.get() shouldBe 1
  }

  it should "close the stream when a chunk fails to parse" in {
    val stream = tracking("id,score,name,active\n1,1.5,ada,true\nx,1.5,bob,false\n")
    val iterator = CsvReader.batches(stream, schema, 1, ',', hasHeader = true, None)
    iterator.next()
    val thrown = the[IllegalArgumentException] thrownBy iterator.next()
    thrown.getMessage should include("line 3")
    stream.closes.get() shouldBe 1
  }

  it should "refuse reads after close" in {
    val iterator =
      CsvReader.batches(
        new ByteArrayInputStream(basic.getBytes(StandardCharsets.UTF_8)),
        schema,
        1,
        ',',
        hasHeader = true,
        None,
      )
    iterator.close()
    the[IllegalStateException] thrownBy iterator.hasNext
  }

  it should "read an empty file as no chunks" in {
    val stream = tracking("")
    val iterator = CsvReader.batches(stream, schema, 4, ',', hasHeader = true, None)
    iterator.hasNext shouldBe false
    stream.closes.get() shouldBe 1
  }

  "the reader" should "close the stream when the buffer size is too small" in {
    val stream = tracking(basic)
    the[IllegalArgumentException] thrownBy CsvReader.readWithBuffer(
      stream,
      schema,
      1,
      ',',
      hasHeader = true,
      None,
      bufferBytes = 8,
    )
    stream.closes.get() shouldBe 1
  }

  "the reader" should "close the stream when the read fails" in {
    val stream = tracking("id,score,name,active\nx,1.5,ada,true\n")
    the[IllegalArgumentException] thrownBy CsvReader.read(
      stream,
      schema,
      ',',
      hasHeader = true,
      None,
    )
    stream.closes.get() shouldBe 1
  }

  it should "close the stream when the arguments are refused before the read starts" in {
    val stream = tracking(basic)
    the[IllegalArgumentException] thrownBy
      CsvReader.read(stream, schema, ',', hasHeader = true, Some(Vector("missing")))
    stream.closes.get() shouldBe 1
    val inferStream = tracking(basic)
    the[IllegalArgumentException] thrownBy CsvReader.infer(inferStream, '"', 10)
    inferStream.closes.get() shouldBe 1
  }

  it should "refuse a record with fewer fields than the schema" in {
    val thrown = the[IllegalArgumentException] thrownBy
      read("id,score,name,active\n1,1.5,ada,true\n2,2.5\n", schema)
    thrown.getMessage shouldBe "line 3: record has 2 fields, the schema has 4"
    val iterator = CsvReader.batches(
      new ByteArrayInputStream("id,score,name,active\n1,1.5\n".getBytes(StandardCharsets.UTF_8)),
      schema,
      10,
      ',',
      hasHeader = true,
      None,
    )
    val batch = the[IllegalArgumentException] thrownBy iterator.next()
    batch.getMessage shouldBe "line 2: record has 2 fields, the schema has 4"
  }

  "infer" should "guess the kinds from the sample and honor the documented rule" in {
    val text =
      """id,name,score,flag,mixed,empty
        |1,ada,1.5,true,anything,
        |2,bob,2.5,false,also,
        |3000000000,carol,3.5,true,more,
        |""".stripMargin
    CsvReader.infer(
      new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)),
      ',',
      1000,
    ) shouldBe
      Vector(
        ColumnField("id", ColumnKind.Int64),
        ColumnField("name", ColumnKind.Utf8),
        ColumnField("score", ColumnKind.Float64),
        ColumnField("flag", ColumnKind.Bool),
        ColumnField("mixed", ColumnKind.Utf8),
        ColumnField("empty", ColumnKind.Utf8),
      )
  }

  it should "make a header-only file all Utf8 and refuse a file with no header" in {
    val headerOnly = "id,name\n"
    CsvReader.infer(
      new ByteArrayInputStream(headerOnly.getBytes(StandardCharsets.UTF_8)),
      ',',
      1000,
    ) shouldBe
      Vector(ColumnField("id", ColumnKind.Utf8), ColumnField("name", ColumnKind.Utf8))
    val empty = the[IllegalArgumentException] thrownBy
      CsvReader.infer(new ByteArrayInputStream(Array.emptyByteArray), ',', 1000)
    empty.getMessage should include("no header record")
  }

  it should "refuse a data record wider than the header" in {
    val thrown = the[IllegalArgumentException] thrownBy
      CsvReader.infer(
        new ByteArrayInputStream("id,name\n1,ada,extra\n".getBytes(StandardCharsets.UTF_8)),
        ',',
        1000,
      )
    thrown.getMessage should include("a data record has 3 fields, the header has 2")
  }

  private def read(
      text: String,
      table: Vector[ColumnField],
      numPartitions: Int = 1,
      delimiter: Char = ',',
      hasHeader: Boolean = true,
      projection: Option[Vector[String]] = None,
  ): Dataset[Row] =
    val in = new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8))
    if numPartitions == 1 then CsvReader.read(in, table, delimiter, hasHeader, projection)
    else CsvReader.readPartitioned(in, table, numPartitions, delimiter, hasHeader, projection)

  private def readBytes(bytes: Array[Byte], table: Vector[ColumnField]) =
    CsvReader.read(new ByteArrayInputStream(bytes), table, ',', hasHeader = true, None)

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

end TestCsvReader
