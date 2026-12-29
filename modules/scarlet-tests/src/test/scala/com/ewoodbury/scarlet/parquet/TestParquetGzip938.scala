package com.ewoodbury.scarlet.parquet

import java.io.{ByteArrayOutputStream, RandomAccessFile}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.sql.DriverManager
import java.time.{LocalDate, LocalDateTime, ZoneOffset}
import java.util.zip.GZIPOutputStream

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{GzipPage, ParquetFormat, ParquetMeta, ThriftReader}

/**
 * GZIP Parquet pages (938): DuckDB-written files read back with every supported kind and nulls,
 * dictionary pages and dictionary-fallback PLAIN pages, an empty file, a corrupt page refused with
 * row-group and column context, and the page codec itself against `java.util.zip`.
 */
class TestParquetGzip938 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("big", ColumnKind.Int64),
    ColumnField("score", ColumnKind.Float64),
    ColumnField("ratio", ColumnKind.Float32),
    ColumnField("active", ColumnKind.Bool),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("small", ColumnKind.Decimal(9, 2)),
    ColumnField("large", ColumnKind.Decimal(18, 4)),
    ColumnField("day", ColumnKind.Date),
    ColumnField("moment", ColumnKind.Timestamp),
  )

  private val day0 = LocalDate.of(2024, 3, 7).toEpochDay.toInt

  private val moment0 =
    LocalDateTime
      .of(2024, 3, 7, 10, 30, 1, 123456000)
      .toInstant(ZoneOffset.UTC)
      .getEpochSecond * 1_000_000L + 123456L

  private val expected = Vector(
    Vector(
      Cell.Int32(1),
      Cell.Int64(10_000_000_000L),
      Cell.Float64(1.5),
      Cell.Float32(0.5f),
      Cell.Bool(true),
      Cell.Utf8("ada"),
      Cell.Decimal(9, 2, 1234L),
      Cell.Decimal(18, 4, 123456789012345678L),
      Cell.Date(day0),
      Cell.Timestamp(moment0),
    ),
    Vector.fill(10)(Cell.Null),
    Vector(
      Cell.Int32(3),
      Cell.Int64(-5L),
      Cell.Float64(-2.5),
      Cell.Float32(-0.25f),
      Cell.Bool(false),
      Cell.Utf8("bob"),
      Cell.Decimal(9, 2, -6789L),
      Cell.Decimal(18, 4, -123456789012345678L),
      Cell.Date(-1),
      Cell.Timestamp(-1L),
    ),
  )

  "a DuckDB-written GZIP file" should "read back every kind with nulls, as read and as batches" in {
    withTempDir { dir =>
      val path = dir.resolve("duck-gzip.parquet")
      duckExecute(
        s"""COPY (
           |  SELECT CAST(id AS INT) AS id,
           |         CAST(big AS BIGINT) AS big,
           |         CAST(score AS DOUBLE) AS score,
           |         CAST(ratio AS REAL) AS ratio,
           |         CAST(active AS BOOLEAN) AS active,
           |         CAST(name AS VARCHAR) AS name,
           |         CAST(small AS DECIMAL(9,2)) AS small,
           |         CAST(large AS DECIMAL(18,4)) AS large,
           |         CAST(day AS DATE) AS day,
           |         CAST(moment AS TIMESTAMP) AS moment
           |  FROM (VALUES
           |    (1, 10000000000, 1.5, 0.5, true, 'ada', '12.34', '12345678901234.5678',
           |     DATE '2024-03-07', TIMESTAMP '2024-03-07 10:30:01.123456'),
           |    (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
           |    (3, -5, -2.5, -0.25, false, 'bob', '-67.89', '-12345678901234.5678',
           |     DATE '1969-12-31', TIMESTAMP '1969-12-31 23:59:59.999999')
           |  ) t(id, big, score, ratio, active, name, small, large, day, moment)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'gzip')""".stripMargin,
      )
      chunkCodecs(path).foreach(found => found shouldBe ParquetFormat.Gzip)
      sameRows(cellsOf(ParquetReader.read(path, schema)), expected)
      val iterator = ParquetReader.batches(path, schema)
      try
        sameRows(
          iterator.toList.flatMap(batch => cellsOf(Dataset.fromColumns(batch))),
          expected,
        )
      finally iterator.close()
    }
  }

  "a GZIP dictionary page" should "decode dictionary-encoded values with nulls" in {
    withTempDir { dir =>
      val path = dir.resolve("duck-dict-gzip.parquet")
      duckExecute(
        s"""COPY (
           |  SELECT (i % 7)::INTEGER AS k,
           |         CASE WHEN i % 5 = 0 THEN NULL ELSE ('cat' || CAST(i % 3 AS VARCHAR)) END AS s
           |  FROM range(2000) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'gzip')""".stripMargin,
      )
      chunkCodecs(path).foreach(found => found shouldBe ParquetFormat.Gzip)
      val encodings = queryRows(
        s"""SELECT DISTINCT encodings FROM parquet_metadata('${path.toString}')
           |WHERE path_in_schema IN ('k', 's')""".stripMargin,
      )
      encodings.flatten.flatten.exists(_.contains("DICTIONARY")) shouldBe true
      val dictSchema = Vector(
        ColumnField("k", ColumnKind.Int32),
        ColumnField("s", ColumnKind.Utf8),
      )
      val rows = cellsOf(ParquetReader.read(path, dictSchema))
      rows.length shouldBe 2000
      rows.headOption shouldBe Some(Vector(Cell.Int32(0), Cell.Null))
      rows.drop(1).headOption shouldBe Some(Vector(Cell.Int32(1), Cell.Utf8("cat1")))
      rows.drop(5).headOption shouldBe Some(Vector(Cell.Int32(5), Cell.Null))
      val iterator = ParquetReader.batches(path, dictSchema)
      try
        val batchRows =
          iterator.toList.flatMap(batch => cellsOf(Dataset.fromColumns(batch)))
        batchRows.length shouldBe 2000
        batchRows.take(6) shouldBe rows.take(6)
      finally iterator.close()
    }
  }

  "a GZIP file with distinct-heavy text" should "read PLAIN fallback pages" in {
    withTempDir { dir =>
      val path = dir.resolve("duck-distinct-gzip.parquet")
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INTEGER) AS k, ('value-' || CAST(i AS VARCHAR)) AS s
           |  FROM range(5000) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'gzip')""".stripMargin,
      )
      chunkCodecs(path).foreach(found => found shouldBe ParquetFormat.Gzip)
      val rows = cellsOf(
        ParquetReader.read(
          path,
          Vector(ColumnField("k", ColumnKind.Int32), ColumnField("s", ColumnKind.Utf8)),
        ),
      )
      rows.length shouldBe 5000
      rows.headOption shouldBe Some(Vector(Cell.Int32(0), Cell.Utf8("value-0")))
      rows.drop(4999).headOption shouldBe Some(Vector(Cell.Int32(4999), Cell.Utf8("value-4999")))
    }
  }

  "an empty GZIP file" should "read as zero rows" in {
    withTempDir { dir =>
      val path = dir.resolve("duck-empty-gzip.parquet")
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INTEGER) AS k FROM range(0) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'gzip')""".stripMargin,
      )
      chunkCodecs(path).foreach(found => found shouldBe ParquetFormat.Gzip)
      cellsOf(ParquetReader.read(path, Vector(ColumnField("k", ColumnKind.Int32)))) shouldBe
        Vector.empty[Vector[Cell]]
    }
  }

  "a corrupt GZIP page" should "name the row group and column" in {
    withTempDir { dir =>
      val good = dir.resolve("gzip-good.parquet")
      duckExecute(
        s"""COPY (SELECT CAST(i AS INTEGER) AS id FROM range(100) t(i))
           |TO '${good.toString}' (FORMAT PARQUET, COMPRESSION 'gzip')""".stripMargin,
      )
      val (payloadOffset, payloadSize) = firstPayload(good)
      val bytes = Files.readAllBytes(good)
      val corrupt = bytes.clone()
      val end = math.min(corrupt.length, payloadOffset + math.max(1, payloadSize))
      java.util.Arrays.fill(corrupt, payloadOffset, end, 0xff.toByte)
      val corruptPath = dir.resolve("gzip-corrupt.parquet")
      val _ = Files.write(corruptPath, corrupt)
      val failure = intercept[IllegalArgumentException] {
        val _ =
          cellsOf(ParquetReader.read(corruptPath, Vector(ColumnField("id", ColumnKind.Int32))))
      }
      failure.getMessage should include("row group 0")
      failure.getMessage should include("column 'id'")
    }
  }

  "the GZIP page codec" should "round-trip a payload at an offset and refuse short or corrupt input" in {
    val payload = "hello parquet".getBytes(StandardCharsets.UTF_8)
    val packed = ByteArrayOutputStream()
    val gzip = new GZIPOutputStream(packed)
    gzip.write(payload)
    gzip.close()
    val compressed = packed.toByteArray
    val out = new Array[Byte](payload.length + 7)
    GzipPage.decompress(compressed, compressed.length, out, 7, payload.length, "test")
    new String(out, 7, payload.length, StandardCharsets.UTF_8) shouldBe "hello parquet"
    val failure = intercept[IllegalArgumentException] {
      GzipPage.decompress(
        compressed.take(compressed.length / 2),
        compressed.length / 2,
        out,
        7,
        payload.length,
        "test",
      )
    }
    failure.getMessage should include("test")
    val plain = new Array[Byte](payload.length)
    val plainFailure = intercept[IllegalArgumentException] {
      GzipPage.decompress(payload, payload.length, plain, 0, payload.length, "test")
    }
    plainFailure.getMessage should include("test")
  }

  private def chunkCodecs(path: Path): Vector[Int] =
    val file = new RandomAccessFile(path.toFile, "r")
    try
      val meta = ParquetMeta.readFooter(file)
      meta.rowGroups.flatMap(_.chunks.map(_.codec))
    finally file.close()

  private def firstPayload(path: Path): (Int, Int) =
    val file = new RandomAccessFile(path.toFile, "r")
    try
      val meta = ParquetMeta.readFooter(file)
      val chunk = meta.rowGroups.headOption
        .flatMap(_.chunks.headOption)
        .getOrElse(fail("expected one row group and one column"))
      file.seek(chunk.dataPageOffset)
      val window = new Array[Byte](1024)
      val read = file.read(window)
      read should be > 0
      val header = ParquetMeta.parsePageHeader(ThriftReader(window))
      (chunk.dataPageOffset.toInt + header.headerBytes, header.compressedSize)
    finally file.close()

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  private def sameRows(actual: Seq[Seq[Cell]], expected: Seq[Seq[Cell]]): Unit =
    actual.length shouldBe expected.length
    actual.zip(expected).foreach { (actualRow, expectedRow) =>
      actualRow.length shouldBe expectedRow.length
      actualRow.zip(expectedRow).foreach { (actualCell, expectedCell) =>
        sameCell(actualCell, expectedCell)
      }
    }

  private def sameCell(actual: Cell, expected: Cell): Unit = (actual, expected) match
    case (Cell.Null, Cell.Null) => ()
    case (Cell.Float64(left), Cell.Float64(right)) =>
      java.lang.Double.doubleToRawLongBits(left) shouldBe
        java.lang.Double.doubleToRawLongBits(right)
    case (Cell.Float32(left), Cell.Float32(right)) =>
      java.lang.Float.floatToRawIntBits(left) shouldBe java.lang.Float.floatToRawIntBits(right)
    case (left, right) => left shouldBe right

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
    val dir = Files.createTempDirectory("scarlet-parquet-gzip")
    try body(dir)
    finally
      val stream = Files.walk(dir)
      try
        stream
          .sorted(java.util.Comparator.reverseOrder())
          .forEach(path => { val _ = Files.deleteIfExists(path) })
      finally stream.close()

end TestParquetGzip938
