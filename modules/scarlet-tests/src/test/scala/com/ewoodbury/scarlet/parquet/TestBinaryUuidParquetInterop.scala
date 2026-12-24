package com.ewoodbury.scarlet.parquet

import java.io.RandomAccessFile
import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{UuidRule, WideInput}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.ParquetMeta

/**
 * DuckDB Parquet interoperability for BINARY and UUID in both directions and all three codecs:
 * DuckDB writes bare BYTE_ARRAY BLOB columns and FIXED_LEN_BYTE_ARRAY(16) UUID columns with a UUID
 * logical annotation; Scarlet reads both annotated and unannotated FIXED(16) UUID columns. Scarlet
 * writes bare BYTE_ARRAY BLOB columns and FIXED(16) columns annotated with the logical UUID type,
 * so DuckDB reads them natively as BLOB and UUID.
 */
class TestBinaryUuidParquetInterop extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val bytesA = BinaryBytes(Array[Byte](1, 2, 3))
  private val bytesB = BinaryBytes(Array[Byte](-1, 0, 127, -128))
  private val emptyBytes = BinaryBytes.empty
  private val u1 = UuidRule.parse("123e4567-e89b-12d3-a456-426614174000")
  private val u2 = UuidRule.parse("00000000-0000-0000-0000-000000000001")
  private val u3 = UuidRule.parse("ffffffff-ffff-ffff-ffff-ffffffffffff")

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("b", ColumnKind.Binary),
    ColumnField("u", ColumnKind.Uuid),
  )

  private val expected = Vector(
    Vector(Cell.Int32(1), Cell.Binary(bytesA), Cell.Uuid(u1._1, u1._2)),
    Vector(Cell.Int32(2), Cell.Binary(bytesB), Cell.Null),
    Vector(Cell.Int32(3), Cell.Null, Cell.Uuid(u2._1, u2._2)),
    Vector(Cell.Int32(4), Cell.Binary(emptyBytes), Cell.Uuid(u3._1, u3._2)),
  )

  private val table = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4)),
      WideInput.nullableBinaries(
        "b",
        Array(bytesA, bytesB, BinaryBytes.empty, emptyBytes),
        Array(true, true, false, true),
      ),
      WideInput.nullableUuids(
        "u",
        Array(u1._1, 0L, u2._1, u3._1),
        Array(u1._2, 0L, u2._2, u3._2),
        Array(true, false, true, true),
      ),
    ),
    1,
  )

  "DuckDB-written BLOB and UUID files" should "read back for uncompressed, Snappy, and Zstd" in {
    withTempDir { dir =>
      Vector(("uncompressed", 0), ("snappy", 1), ("zstd", 6)).foreach { (name, codec) =>
        val path = dir.resolve(s"duck-$name.parquet")
        duckExecute(
          s"""COPY (
             |  SELECT CAST(id AS INT) AS id,
             |         CAST(b AS BLOB) AS b,
             |         CAST(u AS UUID) AS u
             |  FROM (VALUES
             |    (1, from_hex('010203'), UUID '123e4567-e89b-12d3-a456-426614174000'),
             |    (2, from_hex('FF007F80'), NULL),
             |    (3, NULL, UUID '00000000-0000-0000-0000-000000000001'),
             |    (4, from_hex(''), UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff')
             |  ) t(id, b, u)
             |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION '$name', ROW_GROUP_SIZE 2)""".stripMargin,
        )
        chunkCodecs(path).foreach(found => found shouldBe codec)
        cellsOf(ParquetReader.read(path, schema)) shouldBe expected
        val iterator = ParquetReader.batches(path, schema)
        try
          val batches = iterator.toList
          batches.isEmpty shouldBe false
          batches.flatMap(batch => cellsOf(Dataset.fromColumns(batch))) shouldBe expected
        finally iterator.close()
      }
    }
  }

  "Scarlet-written BINARY and UUID files" should "read back through DuckDB for each codec" in {
    withTempDir { dir =>
      Vector(
        ("uncompressed", ParquetCompression.Uncompressed, 0),
        ("snappy", ParquetCompression.Snappy, 1),
        ("zstd", ParquetCompression.Zstd, 6),
      ).foreach { (name, compression, codec) =>
        val path = dir.resolve(s"scarlet-$name.parquet")
        ParquetWriter.write(table, path, rowGroupRows = 2, compression = compression)
        chunkCodecs(path).foreach(found => found shouldBe codec)
        val rows = queryRows(
          s"""SELECT id, hex(b) AS b, CAST(u AS VARCHAR) AS u, typeof(u) AS u_type
             |FROM read_parquet('${path.toString}')
             |ORDER BY id""".stripMargin,
        )
        rows shouldBe Vector(
          Vector(
            Some("1"),
            Some("010203"),
            Some("123e4567-e89b-12d3-a456-426614174000"),
            Some("UUID"),
          ),
          Vector(Some("2"), Some("FF007F80"), None, Some("UUID")),
          Vector(Some("3"), None, Some("00000000-0000-0000-0000-000000000001"), Some("UUID")),
          Vector(
            Some("4"),
            Some(""),
            Some("ffffffff-ffff-ffff-ffff-ffffffffffff"),
            Some("UUID"),
          ),
        )
      }
    }
  }

  private def chunkCodecs(path: Path): Vector[Int] =
    val file = new RandomAccessFile(path.toFile, "r")
    try
      val meta = ParquetMeta.readFooter(file)
      meta.rowGroups.flatMap(_.chunks.map(_.codec))
    finally file.close()

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val _ = statement.execute(sql)
      finally statement.close()
    finally connection.close()

  private def queryRows(sql: String): Vector[Vector[Option[String]]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      val result = statement.executeQuery(sql)
      try
        val columns = result.getMetaData.getColumnCount
        def readRow: Vector[Option[String]] =
          Vector.tabulate(columns)(index => Option(result.getString(index + 1)))
        def loop(acc: Vector[Vector[Option[String]]]): Vector[Vector[Option[String]]] =
          if result.next() then loop(acc :+ readRow) else acc
        loop(Vector.empty)
      finally
        result.close()
        statement.close()
    finally connection.close()

  private def withTempDir(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-binary-uuid-interop")
    try body(dir)
    finally
      val stream = Files.walk(dir)
      try
        stream
          .sorted(java.util.Comparator.reverseOrder())
          .forEach(path => { val _ = Files.deleteIfExists(path) })
      finally stream.close()

end TestBinaryUuidParquetInterop
