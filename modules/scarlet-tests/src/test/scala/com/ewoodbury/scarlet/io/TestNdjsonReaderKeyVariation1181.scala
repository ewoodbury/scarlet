package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, File}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * NDJSON key variation: rows omit keys, add keys absent from the schema, vary key order, and
 * change a field's type between rows. Extra keys are skipped and missing keys read as null,
 * matching DuckDB's `read_json` with an explicit column list, as does an integer in a DOUBLE
 * column. Where a value's JSON type conflicts with the column kind, Scarlet refuses by name
 * instead of coercing the way DuckDB does (truncating `2.5` to `2`, parsing `"3"`, stringifying
 * `42`, or reading `true` as `1`); those DuckDB answers are recorded in the test names. Missing
 * keys, explicit nulls, reordered keys and duplicate keys are already covered by
 * `TestNdjsonKeysUnicode984`.
 */
final class TestNdjsonReaderKeyVariation1181
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    com.ewoodbury.scarlet.execution.ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("i", ColumnKind.Int32),
    ColumnField("f", ColumnKind.Float64),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("b", ColumnKind.Bool),
  )

  private def read(
      text: String,
      projection: Option[Vector[String]] = None,
  ): Dataset[Row] =
    NdjsonReader.read(
      new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)),
      schema,
      projection,
    )

  private def cells(
      text: String,
      projection: Option[Vector[String]] = None,
  ): Vector[Vector[Cell]] =
    IoTestSupport.cellsOf(read(text, projection))

  private def refused(text: String, message: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy read(text)
    thrown.getMessage should include(message)

  /** DuckDB `read_json` with an explicit schema, in file order. */
  private def duck(text: String): Vector[Vector[Cell]] =
    val file = File.createTempFile("ndjson1181", ".json")
    try
      Files.write(file.toPath, text.getBytes(StandardCharsets.UTF_8))
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        val rows =
          val rs = statement.executeQuery(
            s"select * from read_json('${file.getAbsolutePath}', " +
              "columns={'i':'INTEGER','f':'DOUBLE','s':'VARCHAR','b':'BOOLEAN'}, " +
              "auto_detect=false)",
          )
          try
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
          finally rs.close()
        statement.close()
        rows
      finally connection.close()
    finally file.delete()

  private def agree(text: String): Unit =
    cells(text) shouldBe duck(text)

  "extra keys" should "be skipped, matching DuckDB" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree(
      """{"i":1,"f":1.5,"s":"a","b":true,"extra":99}
        |{"i":2,"f":2.5,"s":"b","b":false}
        |""".stripMargin,
    )
  }

  "extra keys" should "be skipped under a projection" in {
    cells(
      "{\"i\":1,\"f\":1.5,\"s\":\"a\",\"b\":true,\"extra\":\"x\"}\n",
      Some(Vector("i", "s")),
    ) shouldBe Vector(Vector(Cell.Int32(1), Cell.Utf8("a")))
  }

  "missing keys beside extra keys" should "read as null, matching DuckDB" in {
    agree(
      """{"i":1,"f":1.5,"s":"a","b":true}
        |{"f":2.5,"s":"b","extra":1}
        |""".stripMargin,
    )
  }

  "an integer in a double column" should "widen, matching DuckDB" in {
    agree(
      """{"i":1,"f":2,"s":"a","b":true}
        |{"i":2,"f":3,"s":"b","b":false}
        |""".stripMargin,
    )
  }

  "a double in an int column" should "stay refused: DuckDB truncates 2.5 to 2" in {
    refused(
      "{\"i\":1,\"f\":1.5,\"s\":\"a\",\"b\":true}\n{\"i\":2.5,\"f\":2.5,\"s\":\"b\",\"b\":false}\n",
      "not a decimal digit",
    )
  }

  "a string in an int column" should "stay refused: DuckDB parses \"3\" as 3" in {
    refused(
      "{\"i\":1,\"f\":1.5,\"s\":\"a\",\"b\":true}\n{\"i\":\"3\",\"f\":2.5,\"s\":\"b\",\"b\":false}\n",
      "column 'i' is Int32, found a string",
    )
  }

  "a number in a string column" should "stay refused: DuckDB stringifies 42" in {
    refused(
      "{\"i\":1,\"f\":1.5,\"s\":\"a\",\"b\":true}\n{\"i\":2,\"f\":2.5,\"s\":42,\"b\":false}\n",
      "column 's' is Utf8, found a number",
    )
  }

  "a boolean in an int column" should "stay refused: DuckDB reads true as 1" in {
    refused(
      "{\"i\":1,\"f\":1.5,\"s\":\"a\",\"b\":true}\n{\"i\":true,\"f\":2.5,\"s\":\"b\",\"b\":false}\n",
      "column 'i' is Int32, found a boolean",
    )
  }
