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
 * NDJSON numeric edges: INT/BIGINT extremes, decimal and exponent notation, DECIMAL scale
 * handling, missing versus explicit nulls, numeric strings, loose number shapes, and malformed
 * values in projected versus unprojected columns. Valid files are compared with DuckDB's
 * `read_json` with an explicit column list; inputs DuckDB accepts but Scarlet's strict grammar
 * refuses are pinned as named refusals, as recorded in the assignment's `## Results`.
 */
class TestNdjsonNumericMissingFields1009 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    com.ewoodbury.scarlet.execution.ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("i", ColumnKind.Int32),
    ColumnField("l", ColumnKind.Int64),
    ColumnField("f", ColumnKind.Float64),
    ColumnField("d", ColumnKind.Decimal(8, 2)),
  )

  private def read(
      text: String,
      table: Vector[ColumnField],
      projection: Option[Vector[String]] = None,
  ): Dataset[Row] =
    NdjsonReader.read(
      new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)),
      table,
      projection,
    )

  private def cells(text: String, table: Vector[ColumnField] = schema): Vector[Vector[Cell]] =
    IoTestSupport.cellsOf(read(text, table))

  private def refused(text: String, message: String, table: Vector[ColumnField] = schema): Unit =
    val thrown = the[IllegalArgumentException] thrownBy read(text, table)
    thrown.getMessage should include(message)

  /** DuckDB `read_json` with an explicit schema, in file order. */
  private def duck(text: String): Vector[Vector[Cell]] =
    val file = File.createTempFile("ndjson1009", ".json")
    try
      Files.write(file.toPath, text.getBytes(StandardCharsets.UTF_8))
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        val rs = statement.executeQuery(
          s"select * from read_json('${file.getAbsolutePath}', " +
            "columns={'i':'INTEGER','l':'BIGINT','f':'DOUBLE','d':'DECIMAL(8,2)'}, " +
            "auto_detect=false) ",
        )
        def loop(): Vector[Vector[Cell]] =
          if rs.next() then
            Vector(
              if rs.getObject(1) == null then Cell.Null else Cell.Int32(rs.getInt(1)),
              if rs.getObject(2) == null then Cell.Null else Cell.Int64(rs.getLong(2)),
              if rs.getObject(3) == null then Cell.Null else Cell.Float64(rs.getDouble(3)),
              if rs.getObject(4) == null then Cell.Null
              else
                val dec = rs.getBigDecimal(4)
                Cell.Decimal(8, 2, dec.movePointRight(2).longValueExact()),
            ) +: loop()
          else Vector.empty
        loop()
      finally connection.close()
    finally file.delete()

  "INT and BIGINT extremes" should "agree with DuckDB, and refuse one past each end" in {
    Class.forName("org.duckdb.DuckDBDriver")
    val text =
      """{"i":-2147483648,"l":-9223372036854775808,"f":1.5,"d":12.34}
        |{"i":2147483647,"l":9223372036854775807,"f":-1.5,"d":-12.34}
        |""".stripMargin
    cells(text) shouldBe Vector(
      Vector(
        Cell.Int32(Int.MinValue),
        Cell.Int64(Long.MinValue),
        Cell.Float64(1.5),
        Cell.Decimal(8, 2, 1234L),
      ),
      Vector(
        Cell.Int32(Int.MaxValue),
        Cell.Int64(Long.MaxValue),
        Cell.Float64(-1.5),
        Cell.Decimal(8, 2, -1234L),
      ),
    )
    cells(text) shouldBe duck(text)
    refused("{\"i\":2147483648}\n", "outside the Int32 range")
    refused("{\"i\":-2147483649}\n", "outside the Int32 range")
    refused("{\"l\":9223372036854775808}\n", "outside the Int64 range")
    refused("{\"l\":-9223372036854775809}\n", "outside the Int64 range")
  }

  "exponent and decimal notation" should "agree with DuckDB for floating columns" in {
    Class.forName("org.duckdb.DuckDBDriver")
    val text =
      """{"f":1e3,"d":1.25}
        |{"f":-2.5E-2,"d":0.05}
        |{"f":1.0,"d":12.3}
        |""".stripMargin
    cells(text) shouldBe Vector(
      Vector(Cell.Null, Cell.Null, Cell.Float64(1000.0), Cell.Decimal(8, 2, 125L)),
      Vector(Cell.Null, Cell.Null, Cell.Float64(-0.025), Cell.Decimal(8, 2, 5L)),
      Vector(Cell.Null, Cell.Null, Cell.Float64(1.0), Cell.Decimal(8, 2, 1230L)),
    )
    cells(text) shouldBe duck(text)
  }

  "exponent and decimal notation into integer columns" should "stay refused" in {
    refused("{\"i\":1e3}\n", "not a decimal digit")
    refused("{\"i\":1.0}\n", "not a decimal digit")
    refused("{\"l\":1e3}\n", "not a decimal digit")
  }

  "negative zero" should "keep its sign for floats and become zero for integers" in {
    val floatSchema = Vector(ColumnField("f", ColumnKind.Float64))
    val negZero = cells("{\"f\":-0}\n", floatSchema)
    negZero.size shouldBe 1
    negZero.headOption.flatMap(_.headOption) match
      case Some(Cell.Float64(value)) =>
        java.lang.Double.doubleToRawLongBits(value) shouldBe
          java.lang.Double.doubleToRawLongBits(-0.0)
      case other => fail(s"expected a Float64, got $other")
    val intSchema = Vector(ColumnField("i", ColumnKind.Int32))
    cells("{\"i\":-0}\n", intSchema) shouldBe Vector(Vector(Cell.Int32(0)))
  }

  "DECIMAL values" should "zero-pad short fractions and refuse extra digits" in {
    val decimalSchema = Vector(ColumnField("d", ColumnKind.Decimal(8, 2)))
    cells("{\"d\":12.3}\n{\"d\":12}\n{\"d\":0.5}\n", decimalSchema) shouldBe Vector(
      Vector(Cell.Decimal(8, 2, 1230L)),
      Vector(Cell.Decimal(8, 2, 1200L)),
      Vector(Cell.Decimal(8, 2, 50L)),
    )
    // DuckDB rounds 12.345 to 12.35; Scarlet's decimal grammar refuses extra digits.
    refused("{\"d\":12.345}\n", "more than 2 fractional digits", decimalSchema)
    refused("{\"d\":1234567.89}\n", "does not fit precision 8", decimalSchema)
  }

  "missing fields and explicit nulls" should "be null in both whole-read and batches" in {
    val text =
      """{"i":1}
        |{"i":null,"l":null,"f":null,"d":null}
        |{"l":7}
        |""".stripMargin
    cells(text) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Null, Cell.Int64(7L), Cell.Null, Cell.Null),
    )
    val chunks = NdjsonReader.batches(
      new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)),
      schema,
      1,
      None,
    )
    val sizes = Iterator
      .continually(chunks.hasNext)
      .takeWhile(identity)
      .map(_ => chunks.next().size)
      .toVector
    sizes shouldBe Vector(schema.size, schema.size, schema.size)
    chunks.hasNext shouldBe false
  }

  "numeric strings where a number is declared" should "stay refused" in {
    refused("{\"i\":\"42\"}\n", "column 'i' is Int32, found a string")
    refused("{\"f\":\"1.5\"}\n", "column 'f' is Float64, found a string")
    refused("{\"d\":\"12.34\"}\n", "column 'd' is Decimal(8,2), found a string")
  }

  "loose number shapes" should "stay refused" in {
    refused("{\"i\":01}\n", "not a JSON number")
    refused("{\"f\":+1}\n", "unexpected value '+'")
    refused("{\"f\":.5}\n", "unexpected value '.'")
    refused("{\"i\":1} x\n", "trailing text after the JSON object")
  }

  "malformed values in a projected column" should "stay refused, in read and batches" in {
    val table =
      Vector(ColumnField("id", ColumnKind.Int32), ColumnField("score", ColumnKind.Float64))
    refused("{\"id\":1,\"score\":\"x\"}\n", "column 'score' is Float64, found a string", table)
    val chunks = NdjsonReader.batches(
      new ByteArrayInputStream("{\"id\":1,\"score\":\"x\"}\n".getBytes(StandardCharsets.UTF_8)),
      table,
      1,
      None,
    )
    val thrown = the[IllegalArgumentException] thrownBy chunks.next()
    thrown.getMessage should include("line 1")
  }

  "malformed values in an unprojected column" should "be skipped with the column" in {
    val table =
      Vector(ColumnField("id", ColumnKind.Int32), ColumnField("score", ColumnKind.Float64))
    val projected = read("{\"id\":1,\"score\":\"x\"}\n", table, Some(Vector("id")))
    IoTestSupport.cellsOf(projected) shouldBe Vector(Vector(Cell.Int32(1)))
    // A malformed number shape in an unprojected column is now refused (assignment 1293).
    val thrown = the[IllegalArgumentException] thrownBy
      read("{\"id\":1,\"score\":01}\n", table, Some(Vector("id")))
    thrown.getMessage should include("not a JSON number")
  }

end TestNdjsonNumericMissingFields1009
