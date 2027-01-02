package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{ParquetMeta, ThriftReader, ThriftStruct}

/**
 * Assignment 1579: a one-byte flip must not turn into a wrong successful read. DuckDB writes the
 * files and DuckDB reads them back; the corrupted files below are ones DuckDB refuses, and Scarlet
 * must refuse them too. Intact files, including a real empty file and files with no page CRCs,
 * still agree with DuckDB.
 *
 * The flip offsets are the ones from `sparklet/investigations/parquet-robustness.md` (seed 1556):
 * 28 for uncompressed and 31 for Snappy hit the first page's definition-level section, and 721,
 * 723, 729, 732 and 736 hit the start of a gzip file's footer. Flips inside raw value bytes are
 * not covered: without a page CRC no reader can tell a changed integer from a real one, and DuckDB
 * accepts those too.
 */
final class TestParquetCorruption1579 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val schema: Vector[ColumnField] = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("s", ColumnKind.Utf8),
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val fixture: String =
    """SELECT CAST(i AS INT) AS id,
      |       CASE WHEN i % 5 = 0 THEN CAST(NULL AS VARCHAR)
      |            ELSE 's' || CAST(i AS VARCHAR) END AS s
      |FROM range(200) t(i)""".stripMargin

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

  private def write(codec: String): Array[Byte] =
    val dir = Files.createTempDirectory(s"scarlet-corruption-1579-$codec")
    val file = dir.resolve("data.parquet")
    try
      duckExecute(
        s"""COPY ($fixture) TO '${file.toString}' (FORMAT PARQUET, COMPRESSION '$codec')""",
      )
      Files.readAllBytes(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private def withBytes[A](bytes: Array[Byte])(body: Path => A): A =
    val file = Files.createTempFile("scarlet-corruption-1579-", ".parquet")
    try
      Files.write(file, bytes)
      body(file)
    finally Files.deleteIfExists(file)

  private def scarletRows(path: Path): Vector[Vector[Cell]] =
    ParquetReader.read(path, schema).collect().toVector.map(_.cells)

  private def duckRows(path: Path): Vector[Vector[Cell]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val rs = statement.executeQuery(
          s"SELECT id, s FROM read_parquet('${path.toString}') ORDER BY id",
        )
        try
          def loop(acc: Vector[Vector[Cell]]): Vector[Vector[Cell]] =
            if rs.next() then
              val id = rs.getInt(1)
              val text = rs.getString(2)
              val cell = if rs.wasNull() then Cell.Null else Cell.Utf8(text)
              loop(acc :+ Vector(Cell.Int32(id), cell))
            else acc
          loop(Vector.empty)
        finally rs.close()
      finally statement.close()
    finally connection.close()

  private def duckRefuses(path: Path): Boolean =
    try
      duckRows(path)
      false
    catch case _: Exception => true

  private def scarletRefuses(bytes: Array[Byte]): Boolean =
    withBytes(bytes) { path =>
      try
        scarletRows(path)
        false
      catch case _: Exception => true
    }

  private def flipped(bytes: Array[Byte], offset: Int): Array[Byte] =
    val copy = bytes.clone()
    copy(offset) = (copy(offset) ^ 0xff).toByte
    copy

  "intact files" should "agree with DuckDB under each codec" in {
    for codec <- Vector("uncompressed", "snappy", "gzip", "zstd") do
      withBytes(write(codec)) { path =>
        scarletRows(path) shouldBe duckRows(path)
      }
  }

  "a real empty file" should "read as zero rows, not as damage" in {
    val dir = Files.createTempDirectory("scarlet-corruption-1579-empty")
    val file = dir.resolve("empty.parquet")
    try
      duckExecute(
        s"""COPY (SELECT CAST(i AS INT) AS id, CAST('s' || CAST(i AS VARCHAR) AS VARCHAR) AS s FROM range(0) t(i)) TO '${file.toString}' (FORMAT PARQUET)""",
      )
      scarletRows(file) shouldBe Vector.empty[Vector[Cell]]
      duckRows(file) shouldBe Vector.empty[Vector[Cell]]
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)
  }

  "definition-level flips" should "refuse, as DuckDB refuses them" in {
    for (codec, offset) <- Vector(("uncompressed", 28), ("snappy", 31)) do
      val damaged = flipped(write(codec), offset)
      withBytes(damaged) { path => duckRefuses(path) shouldBe true }
      scarletRefuses(damaged) shouldBe true
  }

  "gzip footer flips" should "refuse, as DuckDB refuses them" in {
    for offset <- Vector(721, 723, 729, 732, 736) do
      val damaged = flipped(write("gzip"), offset)
      withBytes(damaged) { path => duckRefuses(path) shouldBe true }
      scarletRefuses(damaged) shouldBe true
  }

  "a page header" should "keep the CRC field its writer recorded" in {
    val out = new java.io.ByteArrayOutputStream()
    val header = new ThriftStruct(out)
    header.intField(1, 0) // DATA_PAGE
    header.intField(2, 8) // uncompressed size
    header.intField(3, 8) // compressed size
    header.intField(4, 0x12345678L) // CRC
    header.structField(5) { nested =>
      nested.intField(1, 2) // num values
      nested.intField(2, 0) // PLAIN
      nested.intField(3, 3) // RLE definition levels
      nested.intField(4, 3) // RLE repetition levels
    }
    header.stop()
    val parsed = ParquetMeta.parsePageHeader(ThriftReader(out.toByteArray))
    parsed.crc shouldBe Some(0x12345678)
    parsed.numValues shouldBe 2
  }
