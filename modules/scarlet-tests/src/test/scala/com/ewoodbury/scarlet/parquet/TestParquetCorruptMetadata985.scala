package com.ewoodbury.scarlet.parquet

import java.nio.file.Files
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Corrupt Parquet metadata must fail clearly, never return rows. Controls are DuckDB-written files
 * (valid rows, zero rows, all-NULL columns); the bad cases are truncations and mutations of one
 * good DuckDB file. Every bad case raises `IllegalArgumentException` with a named reason. No
 * Parquet decoding is changed: all of these already fail on current main.
 */
class TestParquetCorruptMetadata985 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
  )

  private def cellsOf(collection: com.ewoodbury.scarlet.api.Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  private def duckBytes(query: String): Array[Byte] =
    val dir = Files.createTempDirectory("corrupt985")
    val file = dir.resolve("data.parquet")
    try
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        try
          statement.execute(
            s"COPY ($query) TO '${file.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')",
          )
        finally statement.close()
      finally connection.close()
      Files.readAllBytes(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private val goodQuery =
    "SELECT CAST(i AS INT) AS id, ('n' || CAST(i AS VARCHAR)) AS name FROM generate_series(1, 5) t(i)"

  private def readBytes(bytes: Array[Byte]): Vector[Vector[Cell]] =
    val dir = Files.createTempDirectory("corrupt985")
    val file = dir.resolve("data.parquet")
    try
      Files.write(file, bytes)
      cellsOf(ParquetReader.read(file, schema))
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private def refused(bytes: Array[Byte], message: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy readBytes(bytes)
    thrown.getMessage should include(message)

  private def refusedClearly(bytes: Array[Byte]): Unit =
    val thrown = the[IllegalArgumentException] thrownBy readBytes(bytes)
    thrown.getMessage.nonEmpty shouldBe true

  private val good: Array[Byte] = duckBytes(goodQuery)

  "a valid DuckDB file" should "read back cell for cell" in {
    readBytes(good) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Utf8("n1")),
      Vector(Cell.Int32(2), Cell.Utf8("n2")),
      Vector(Cell.Int32(3), Cell.Utf8("n3")),
      Vector(Cell.Int32(4), Cell.Utf8("n4")),
      Vector(Cell.Int32(5), Cell.Utf8("n5")),
    )
  }

  "a zero-row DuckDB file" should "read as no rows" in {
    readBytes(duckBytes(s"$goodQuery WHERE false")) shouldBe Vector.empty[Vector[Cell]]
  }

  "an all-NULL DuckDB file" should "read as null rows" in {
    val query =
      "SELECT CAST(NULL AS INT) AS id, CAST(NULL AS VARCHAR) AS name FROM generate_series(1, 3) t(i)"
    readBytes(duckBytes(query)) shouldBe Vector(
      Vector(Cell.Null, Cell.Null),
      Vector(Cell.Null, Cell.Null),
      Vector(Cell.Null, Cell.Null),
    )
  }

  "an empty file" should "be refused" in {
    refused(Array.emptyByteArray, "the file is too short to be Parquet")
  }

  "a file cut inside the header" should "be refused" in {
    refused(good.take(8), "the file is too short to be Parquet")
  }

  "a file cut inside the magic" should "be refused" in {
    refused(good.take(4), "the file is too short to be Parquet")
  }

  "a file cut in the middle" should "be refused" in {
    refused(good.take(good.length / 2), "the file does not end with the Parquet magic")
  }

  "a file cut inside the footer" should "be refused" in {
    refused(good.dropRight(4), "the file does not end with the Parquet magic")
  }

  "a file cut inside the footer length" should "be refused" in {
    refused(good.dropRight(8), "the file does not end with the Parquet magic")
  }

  "wrong head magic" should "be refused" in {
    val bad = good.clone()
    bad(0) = 'X'.toByte
    refused(bad, "the file does not start with the Parquet magic")
  }

  "wrong tail magic" should "be refused" in {
    val bad = good.clone()
    bad(bad.length - 1) = 'X'.toByte
    refused(bad, "the file does not end with the Parquet magic")
  }

  "a footer length larger than the file" should "be refused" in {
    val bad = good.clone()
    bad(bad.length - 8) = 0x7f.toByte
    bad(bad.length - 7) = 0x7f.toByte
    bad(bad.length - 6) = 0x7f.toByte
    bad(bad.length - 5) = 0x7f.toByte
    refused(bad, "the Parquet footer length")
  }

  "a zero footer length" should "be refused" in {
    val bad = good.clone()
    bad(bad.length - 8) = 0
    bad(bad.length - 7) = 0
    bad(bad.length - 6) = 0
    bad(bad.length - 5) = 0
    refused(bad, "the Parquet footer length")
  }

  "a negative footer length" should "be refused" in {
    val bad = good.clone()
    bad(bad.length - 8) = 0xff.toByte
    bad(bad.length - 7) = 0xff.toByte
    bad(bad.length - 6) = 0xff.toByte
    bad(bad.length - 5) = 0xff.toByte
    refused(bad, "the Parquet footer length")
  }

  "a mutated footer byte" should "be refused" in {
    val bad = good.clone()
    bad(bad.length - 12) = 0x7f.toByte
    refusedClearly(bad)
  }

  "a mutated byte in the body" should "be refused" in {
    val bad = good.clone()
    bad(bad.length / 2) = 0x7f.toByte
    refusedClearly(bad)
  }
