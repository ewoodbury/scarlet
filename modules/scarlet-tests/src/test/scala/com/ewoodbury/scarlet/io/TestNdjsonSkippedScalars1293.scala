package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, File}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row, ScarletUserFailure}

/**
 * NDJSON skipped scalar validation (assignment 1293): a malformed top-level number or string in an
 * unprojected or unknown key is refused, while syntactically valid skipped values, including
 * numbers too large for Long and values of the wrong kind, are still ignored.
 */
class TestNdjsonSkippedScalars1293 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    com.ewoodbury.scarlet.execution.ExecutionModuleSupport.initialize()

  private val table =
    Vector(ColumnField("id", ColumnKind.Int32), ColumnField("score", ColumnKind.Float64))

  private def read(
      text: String,
      projection: Option[Vector[String]] = Some(Vector("id")),
  ): Dataset[Row] =
    NdjsonReader.read(
      new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)),
      table,
      projection,
    )

  private def cells(text: String): Vector[Vector[Cell]] =
    IoTestSupport.cellsOf(read(text))

  private def refused(
      text: String,
      message: String,
      projection: Option[Vector[String]] = Some(Vector("id")),
  ): Unit =
    val thrown = the[IllegalArgumentException] thrownBy read(text, projection)
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage should include(message)

  private val malformedNumbers: Vector[String] = Vector("01", "1.", "1e", "+1", "-")

  "skipped numbers" should "refuse malformed shapes in a declared unprojected column" in {
    malformedNumbers.foreach { shape =>
      refused(s"{\"id\":1,\"score\":$shape}\n", "not a JSON number")
    }
  }

  it should "refuse malformed shapes under an unknown key" in {
    malformedNumbers.foreach { shape =>
      refused(s"{\"id\":1,\"extra\":$shape}\n", "not a JSON number", Some(Vector("id")))
    }
  }

  it should "refuse malformed numbers in batches" in {
    val chunks = NdjsonReader.batches(
      new ByteArrayInputStream("{\"id\":1,\"score\":01}\n".getBytes(StandardCharsets.UTF_8)),
      table,
      1,
      Some(Vector("id")),
    )
    val thrown = the[IllegalArgumentException] thrownBy chunks.next()
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage should include("line 1")
    thrown.getMessage should include("not a JSON number")
  }

  it should "accept syntactically valid skipped numbers, even beyond Long" in {
    cells("{\"id\":1,\"score\":0}\n") shouldBe Vector(Vector(Cell.Int32(1)))
    cells("{\"id\":1,\"score\":-0}\n") shouldBe Vector(Vector(Cell.Int32(1)))
    cells("{\"id\":1,\"score\":1.5e-3}\n") shouldBe Vector(Vector(Cell.Int32(1)))
    cells("{\"id\":1,\"score\":123456789012345678901234}\n") shouldBe Vector(Vector(Cell.Int32(1)))
    cells("{\"id\":1,\"extra\":1e999}\n") shouldBe Vector(Vector(Cell.Int32(1)))
  }

  it should "accept skipped literals and type-mismatched values" in {
    cells("{\"id\":1,\"extra\":true}\n") shouldBe Vector(Vector(Cell.Int32(1)))
    cells("{\"id\":1,\"extra\":false}\n") shouldBe Vector(Vector(Cell.Int32(1)))
    cells("{\"id\":1,\"extra\":null}\n") shouldBe Vector(Vector(Cell.Int32(1)))
    cells("{\"id\":1,\"score\":\"x\"}\n") shouldBe Vector(Vector(Cell.Int32(1)))
    cells("{\"id\":1,\"score\":true}\n") shouldBe Vector(Vector(Cell.Int32(1)))
  }

  "skipped strings" should "refuse an invalid escape" in {
    refused("{\"id\":1,\"score\":\"a\\qb\"}\n", "invalid escape")
  }

  it should "refuse a raw control character" in {
    refused("{\"id\":1,\"score\":\"a\u0001b\"}\n", "control character")
  }

  it should "refuse a short unicode escape" in {
    refused("{\"id\":1,\"score\":\"a\\u12\"}\n", "invalid unicode escape")
  }

  it should "accept escaped strings" in {
    cells("{\"id\":1,\"score\":\"a\\n\\t\\\"\\\\\"}\n") shouldBe Vector(Vector(Cell.Int32(1)))
    cells("{\"id\":1,\"score\":\"\\u00e9\"}\n") shouldBe Vector(Vector(Cell.Int32(1)))
  }

  it should "still skip nested objects and arrays without validating their contents" in {
    cells("{\"id\":1,\"extra\":{\"score\":01,\"s\":\"\\q\"}}\n") shouldBe Vector(
      Vector(Cell.Int32(1)),
    )
    cells("{\"id\":1,\"extra\":[01,\"\\q\"]}\n") shouldBe Vector(Vector(Cell.Int32(1)))
  }

  "valid skipped values" should "match DuckDB selecting only the projected column" in {
    Class.forName("org.duckdb.DuckDBDriver")
    val text =
      """{"id":1,"score":0}
        |{"id":2,"score":-0}
        |{"id":3,"score":1.5e-3}
        |{"id":4,"score":"x"}
        |{"id":5,"score":true}
        |""".stripMargin
    val file = File.createTempFile("ndjson1293", ".json")
    try
      Files.write(file.toPath, text.getBytes(StandardCharsets.UTF_8))
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        try
          val rs = statement.executeQuery(
            s"select id from read_json('${file.getAbsolutePath}', columns={'id':'INTEGER','score':'DOUBLE'}, auto_detect=false)",
          )
          def loop(): Vector[Vector[Cell]] =
            if rs.next() then Vector(Vector(Cell.Int32(rs.getInt(1)))) ++ loop()
            else Vector.empty
          cells(text) shouldBe loop()
        finally statement.close()
      finally connection.close()
    finally file.delete()
  }

end TestNdjsonSkippedScalars1293
