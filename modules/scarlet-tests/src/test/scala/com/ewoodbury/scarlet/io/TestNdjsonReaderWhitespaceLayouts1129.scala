package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, File}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * Assignment 1129: NDJSON whitespace layouts — blank lines, CRLF and CR-only endings, a UTF-8 BOM,
 * trailing and leading whitespace, a missing final newline, and very long lines. Layouts agree
 * with DuckDB's `read_json` except CR-only endings, which DuckDB rejects as malformed JSON while
 * Scarlet accepts (pinned Scarlet-only, as for CSV). A BOM on a later line is rejected by both
 * engines; Scarlet names the line.
 */
class TestNdjsonReaderWhitespaceLayouts1129
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    com.ewoodbury.scarlet.execution.ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("score", ColumnKind.Float64),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("active", ColumnKind.Bool),
  )

  private def scarlet(text: String): Vector[Vector[Cell]] =
    IoTestSupport.cellsOf(
      NdjsonReader.read(new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)), schema),
    )

  /** DuckDB `read_json` with an explicit schema, in file order. */
  private def duck(text: String): Vector[Vector[Cell]] =
    val file = File.createTempFile("ndjson1129", ".json")
    try
      Files.write(file.toPath, text.getBytes(StandardCharsets.UTF_8))
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val rs = connection
          .createStatement()
          .executeQuery(
            s"select * from read_json('${file.getAbsolutePath}', " +
              "columns={'id':'INTEGER','score':'DOUBLE','name':'VARCHAR','active':'BOOLEAN'}, " +
              "auto_detect=false)",
          )
        def loop(): Vector[Vector[Cell]] =
          if rs.next() then
            Vector(
              if rs.getObject(1) == null then Cell.Null else Cell.Int32(rs.getInt(1)),
              if rs.getObject(2) == null then Cell.Null else Cell.Float64(rs.getDouble(2)),
              if rs.getObject(3) == null then Cell.Null else Cell.Utf8(rs.getString(3)),
              if rs.getObject(4) == null then Cell.Null else Cell.Bool(rs.getBoolean(4)),
            ) +: loop()
          else Vector.empty
        loop()
      finally connection.close()
    finally file.delete()

  private val first = Vector(Cell.Int32(1), Cell.Null, Cell.Utf8("ada"), Cell.Null)
  private val second = Vector(Cell.Int32(2), Cell.Null, Cell.Utf8("bob"), Cell.Null)

  private def agree(text: String, expected: Vector[Vector[Cell]]): Unit =
    scarlet(text) shouldBe expected
    scarlet(text) shouldBe duck(text)

  "blank lines and surrounding whitespace" should "agree with DuckDB" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree(
      "\n{\"id\":1,\"name\":\"ada\"}\n\n   \n{\"id\":2,\"name\":\"bob\"}\n\n",
      Vector(first, second),
    )
    agree(
      "{\"id\":1,\"name\":\"ada\"}   \n{\"id\":2,\"name\":\"bob\"}\t \n",
      Vector(first, second),
    )
    agree(
      "  {\"id\":1,\"name\":\"ada\"}\n\t{\"id\":2,\"name\":\"bob\"}\n",
      Vector(first, second),
    )
  }

  it should "agree on line endings and a missing final newline" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree(
      "{\"id\":1,\"name\":\"ada\"}\r\n{\"id\":2,\"name\":\"bob\"}\r\n",
      Vector(first, second),
    )
    agree(
      "{\"id\":1,\"name\":\"ada\"}\r\n{\"id\":2,\"name\":\"bob\"}\n",
      Vector(first, second),
    )
    agree(
      "{\"id\":1,\"name\":\"ada\"}\n{\"id\":2,\"name\":\"bob\"}",
      Vector(first, second),
    )
  }

  it should "agree on a leading BOM, an empty file, and blank-only input" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree(
      "\uFEFF{\"id\":1,\"name\":\"ada\"}\n{\"id\":2,\"name\":\"bob\"}\n",
      Vector(first, second),
    )
    agree("\uFEFF\n{\"id\":1,\"name\":\"ada\"}\n", Vector(first))
    agree("", Vector.empty)
    agree("\n  \n\n", Vector.empty)
  }

  it should "agree on a very long line" in {
    Class.forName("org.duckdb.DuckDBDriver")
    val longName = "x" * 10000
    val text = s"{\"id\":1,\"name\":\"$longName\"}\n{\"id\":2,\"name\":\"bob\"}\n"
    agree(
      text,
      Vector(Vector(Cell.Int32(1), Cell.Null, Cell.Utf8(longName), Cell.Null), second),
    )
  }

  it should "accept CR-only endings, which DuckDB rejects as malformed" in {
    scarlet("{\"id\":1,\"name\":\"ada\"}\r{\"id\":2,\"name\":\"bob\"}\r") shouldBe Vector(
      first,
      second,
    )
  }

  it should "reject a BOM on a later line, naming the line" in {
    val thrown = the[IllegalArgumentException] thrownBy
      scarlet("{\"id\":1,\"name\":\"ada\"}\n\uFEFF{\"id\":2,\"name\":\"bob\"}\n")
    thrown.getMessage should include("line 2")
    thrown.getMessage should include("a record must be one JSON object")
  }

  "the chunked batches path" should "skip blank lines and CRLF endings per chunk" in {
    val iterator =
      NdjsonReader.batches(
        new ByteArrayInputStream(
          "\n{\"id\":1,\"name\":\"ada\"}\r\n\r\n{\"id\":2,\"name\":\"bob\"}".getBytes(
            StandardCharsets.UTF_8,
          ),
        ),
        schema,
        1,
        None,
      )
    val chunks = Vector(iterator.next(), iterator.next())
    chunks.map(_.size) shouldBe Vector(4, 4)
    iterator.hasNext shouldBe false
  }
