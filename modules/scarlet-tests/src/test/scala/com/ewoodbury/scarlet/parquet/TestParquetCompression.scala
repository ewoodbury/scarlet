package com.ewoodbury.scarlet.parquet

import java.io.{ByteArrayOutputStream, RandomAccessFile}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.sql.DriverManager
import java.time.{LocalDate, LocalDateTime, ZoneOffset}
import java.util.zip.ZipFile

import scala.annotation.tailrec
import scala.jdk.CollectionConverters.*

import io.airlift.compress.snappy.SnappyCompressor
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{
  ParquetFormat,
  ParquetMeta,
  Thrift,
  ThriftReader,
  ThriftStruct,
}

/**
 * Parquet page compression: writer/reader round-trips for UNCOMPRESSED, SNAPPY, and ZSTD with
 * codec metadata checks, DuckDB interoperability in both directions, uncompressed compatibility,
 * corrupt and truncated compressed page refusals with row-group and column context, and the
 * pure-Java dependency isolation of aircompressor.
 */
class TestParquetCompression extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  private val present = Array(true, false, true)

  private val table = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("id", Array(1, 0, 3), present),
      WideInput.nullableLongs("big", Array(10_000_000_000L, 0L, -5L), present),
      WideInput.nullableDoubles("score", Array(1.5, 0.0, -2.5), present),
      WideInput.nullableFloats("ratio", Array(0.5f, 0.0f, -0.25f), present),
      WideInput.nullableBools("active", Array(true, false, false), present),
      WideInput.nullableStrings("name", Array("ada", "", "bob"), present),
      WideInput.nullableDecimals("small", 9, 2, Array(1234L, 0L, -6789L), present),
      WideInput.nullableDecimals(
        "large",
        18,
        4,
        Array(123456789012345678L, 0L, -123456789012345678L),
        present,
      ),
      WideInput.nullableDates("day", Array(day0, 0, -1), present),
      WideInput.nullableTimestamps("moment", Array(moment0, 0L, -1L), present),
    ),
    1,
  )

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

  "writer and reader" should "round-trip every kind with each codec and write the codec id" in {
    withTempDir { dir =>
      val cases = Vector(
        (ParquetCompression.Uncompressed, 0),
        (ParquetCompression.Snappy, 1),
        (ParquetCompression.Zstd, 6),
      )
      cases.foreach { (compression, codec) =>
        val path =
          dir.resolve(s"${labelOf(compression)}.parquet")
        ParquetWriter.write(table, path, rowGroupRows = 2, compression = compression)
        val codecs = chunkCodecs(path)
        codecs.isEmpty shouldBe false
        codecs.foreach(found => found shouldBe codec)
        sameRows(cellsOf(ParquetReader.read(path, schema)), expected)
        val iterator = ParquetReader.batches(path, schema)
        try
          val batches = iterator.toList
          batches.length shouldBe 2
          sameRows(
            batches.flatMap(batch => cellsOf(Dataset.fromColumns(batch))),
            expected,
          )
        finally iterator.close()
      }
    }
  }

  "DuckDB-written files" should "read back Snappy and Zstd with every supported kind and nulls" in {
    withTempDir { dir =>
      Vector(("snappy", 1), ("zstd", 6)).foreach { (name, codec) =>
        val path = dir.resolve(s"duck-$name.parquet")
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
             |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION '$name')""".stripMargin,
        )
        chunkCodecs(path).foreach(found => found shouldBe codec)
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
  }

  "a compressed DuckDB dictionary page" should "decode Snappy and Zstd" in {
    withTempDir { dir =>
      Vector(("snappy", 1), ("zstd", 6)).foreach { (name, codec) =>
        val path = dir.resolve(s"duck-dict-$name.parquet")
        duckExecute(
          s"""COPY (
             |  SELECT (i % 7)::INTEGER AS k,
             |         CASE WHEN i % 5 = 0 THEN NULL ELSE ('cat' || CAST(i % 3 AS VARCHAR)) END AS s
             |  FROM range(2000) t(i)
             |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION '$name')""".stripMargin,
        )
        chunkCodecs(path).foreach(found => found shouldBe codec)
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
  }

  "Scarlet-written compressed files" should "read back through DuckDB" in {
    withTempDir { dir =>
      Vector(("snappy", ParquetCompression.Snappy), ("zstd", ParquetCompression.Zstd)).foreach {
        (name, compression) =>
          val path = dir.resolve(s"scarlet-$name.parquet")
          ParquetWriter.write(table, path, compression = compression)
          val rows = queryRows(
            s"""SELECT id, big, score, ratio, active, name, small, large, day, moment
               |FROM read_parquet('${path.toString}')
               |ORDER BY id NULLS LAST""".stripMargin,
          )
          rows shouldBe Vector(
            Vector(
              Some("1"),
              Some("10000000000"),
              Some("1.5"),
              Some("0.5"),
              Some("true"),
              Some("ada"),
              Some("12.34"),
              Some("12345678901234.5678"),
              Some("2024-03-07"),
              Some("2024-03-07 10:30:01.123456"),
            ),
            Vector(
              Some("3"),
              Some("-5"),
              Some("-2.5"),
              Some("-0.25"),
              Some("false"),
              Some("bob"),
              Some("-67.89"),
              Some("-12345678901234.5678"),
              Some("1969-12-31"),
              Some("1969-12-31 23:59:59.999999"),
            ),
            Vector.fill(10)(None),
          )
      }
    }
  }

  "uncompressed files" should "remain the default and still read" in {
    withTempDir { dir =>
      val path = dir.resolve("default.parquet")
      ParquetWriter.write(table, path)
      val codecs = chunkCodecs(path)
      codecs.isEmpty shouldBe false
      codecs.foreach(found => found shouldBe ParquetFormat.Uncompressed)
      sameRows(cellsOf(ParquetReader.read(path, schema)), expected)
    }
  }

  "a mismatched uncompressed page" should "refuse truncated and oversized payloads by row group and column" in {
    val singleSchema = Vector(ColumnField("id", ColumnKind.Int32))
    val singleTable = DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array(1, 2, 3))), 1)
    val validRows = Vector(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
    withTempDir { dir =>
      val validPath = dir.resolve("uncompressed-valid.parquet")
      ParquetWriter.write(singleTable, validPath)
      chunkCodecs(validPath).foreach(found => found shouldBe ParquetFormat.Uncompressed)
      sameRows(cellsOf(ParquetReader.read(validPath, singleSchema)), validRows)
      Vector(("truncated", 16, 8), ("oversized", 4, 12)).foreach { (name, claimed, actual) =>
        val payload = Array.fill[Byte](actual)(0x01.toByte)
        val path = dir.resolve(s"uncompressed-$name.parquet")
        val _ = Files.write(path, mismatchedUncompressedFile(claimed, payload))
        val failure = intercept[IllegalArgumentException] {
          val _ = cellsOf(ParquetReader.read(path, singleSchema))
        }
        failure.getMessage should include("row group 0")
        failure.getMessage should include("column 'id'")
        failure.getMessage should include("uncompressed page payload")
        failure.getMessage should include(s"header expects $claimed")
      }
    }
  }

  "a corrupt or truncated compressed page" should "name the row group and column" in {
    val singleSchema = Vector(ColumnField("id", ColumnKind.Int32))
    val singleTable = DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array(1, 2, 3))), 1)
    withTempDir { dir =>
      Vector(
        ("snappy", ParquetCompression.Snappy),
        ("zstd", ParquetCompression.Zstd),
      ).foreach { (name, compression) =>
        val good = dir.resolve(s"$name-good.parquet")
        ParquetWriter.write(singleTable, good, compression = compression)
        val (payloadOffset, payloadSize) = firstPayload(good)
        val bytes = Files.readAllBytes(good)
        val corrupt = bytes.clone()
        val end = math.min(corrupt.length, payloadOffset + math.max(1, payloadSize))
        java.util.Arrays.fill(corrupt, payloadOffset, end, 0xff.toByte)
        val corruptPath = dir.resolve(s"$name-corrupt.parquet")
        val _ = Files.write(corruptPath, corrupt)
        val corruptFailure = intercept[IllegalArgumentException] {
          val _ = cellsOf(ParquetReader.read(corruptPath, singleSchema))
        }
        corruptFailure.getMessage should include("row group 0")
        corruptFailure.getMessage should include("column 'id'")

        val truncatedPath = dir.resolve(s"$name-truncated.parquet")
        val _ = Files.write(truncatedPath, truncatedCompressedFile(compression))
        val truncatedFailure = intercept[IllegalArgumentException] {
          val _ = cellsOf(ParquetReader.read(truncatedPath, singleSchema))
        }
        truncatedFailure.getMessage should include("row group 0")
        truncatedFailure.getMessage should include("column 'id'")
      }
    }
  }

  "the aircompressor dependency" should "be pure Java and only on scarlet-parquet" in {
    val jar = Path.of(
      classOf[SnappyCompressor].getProtectionDomain.getCodeSource.getLocation.toURI,
    )
    jar.getFileName.toString should include("aircompressor-2.0.3")
    val zip = new ZipFile(jar.toFile)
    try
      zip
        .entries()
        .asScala
        .exists(entry =>
          val name = entry.getName
          name.endsWith(".so") || name.endsWith(".dll") || name.endsWith(".dylib") ||
          name.endsWith(".jnilib"),
        ) shouldBe false
    finally zip.close()
    val build = findBuildSbt(Path.of("").toAbsolutePath).getOrElse(fail("build.sbt not found"))
    val lines = Files.readAllLines(build, StandardCharsets.UTF_8).asScala.toVector
    val dep = lines.zipWithIndex.filter { (line, _) =>
      line.contains("\"io.airlift\" % \"aircompressor\" % \"2.0.3\"")
    }
    dep.length shouldBe 1
    val depIndex = dep.headOption.map(_._2).getOrElse(fail("missing aircompressor dependency"))
    val owner = lines
      .take(depIndex + 1)
      .findLast(_.trim.startsWith("lazy val "))
      .getOrElse(fail("aircompressor dependency has no owning project"))
    owner should include("`scarlet-parquet`")
    owner should not include "`scarlet-io`"
    owner should not include "`scarlet-core`"
    owner should not include "`scarlet`"
  }

  private def labelOf(compression: ParquetCompression): String = compression match
    case ParquetCompression.Uncompressed => "uncompressed"
    case ParquetCompression.Snappy => "snappy"
    case ParquetCompression.Zstd => "zstd"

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

  private def mismatchedUncompressedFile(claimed: Int, payload: Array[Byte]): Array[Byte] =
    val header = pageHeader(3, claimed, payload.length)
    val footer =
      truncatedFooter(ParquetCompression.Uncompressed, header.length, claimed, payload.length)
    val out = ByteArrayOutputStream()
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    out.write(header)
    out.write(payload)
    out.write(footer)
    out.write(littleEndianLength(footer.length))
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    out.toByteArray

  private def truncatedCompressedFile(compression: ParquetCompression): Array[Byte] =
    val fullPayload = Array.fill[Byte](24)(0x7f.toByte)
    val written = fullPayload.length / 2
    val header = pageHeader(3, 16, fullPayload.length)
    val footer = truncatedFooter(compression, header.length, fullPayload.length, written)
    val out = ByteArrayOutputStream()
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    out.write(header)
    out.write(fullPayload.take(written))
    out.write(footer)
    out.write(littleEndianLength(footer.length))
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    out.toByteArray

  private def pageHeader(numValues: Int, uncompressedSize: Int, compressedSize: Int): Array[Byte] =
    val header = ThriftStruct(ByteArrayOutputStream())
    header.intField(1, ParquetFormat.DataPage.toLong)
    header.intField(2, uncompressedSize.toLong)
    header.intField(3, compressedSize.toLong)
    header.structField(5) { data =>
      data.intField(1, numValues.toLong)
      data.intField(2, ParquetFormat.Plain.toLong)
      data.intField(3, ParquetFormat.Rle.toLong)
      data.intField(4, ParquetFormat.Rle.toLong)
    }
    header.stop()
    header.bytes

  private def truncatedFooter(
      compression: ParquetCompression,
      headerLength: Int,
      fullCompressed: Int,
      written: Int,
  ): Array[Byte] =
    val metaOut = ByteArrayOutputStream()
    val meta = ThriftStruct(metaOut)
    meta.intField(1, 1L)
    meta.listHeader(2, 2, Thrift.StructType)
    meta.listStruct { root =>
      root.textField(4, "schema")
      root.intField(5, 1L)
    }
    meta.listStruct { element =>
      element.intField(1, ParquetFormat.TypeInt32.toLong)
      element.intField(3, ParquetFormat.RepetitionOptional.toLong)
      element.textField(4, "id")
    }
    meta.longField(3, 3L)
    meta.listHeader(4, 1, Thrift.StructType)
    meta.listStruct { rowGroup =>
      rowGroup.listHeader(1, 1, Thrift.StructType)
      rowGroup.listStruct { columnChunk =>
        columnChunk.longField(2, 4L)
        columnChunk.structField(3) { metaData =>
          metaData.intField(1, ParquetFormat.TypeInt32.toLong)
          metaData.listHeader(2, 2, Thrift.I32)
          metaData.intElement(ParquetFormat.Plain.toLong)
          metaData.intElement(ParquetFormat.Rle.toLong)
          metaData.listHeader(3, 1, Thrift.Binary)
          metaData.stringElement("id")
          metaData.intField(4, compression.codecId.toLong)
          metaData.longField(5, 3L)
          metaData.longField(6, (headerLength + fullCompressed).toLong)
          metaData.longField(7, (headerLength + written).toLong)
          metaData.longField(9, 4L)
        }
      }
      rowGroup.longField(2, (headerLength + fullCompressed).toLong)
      rowGroup.longField(3, 3L)
    }
    meta.textField(6, "scarlet-parquet")
    meta.stop()
    meta.bytes

  private def littleEndianLength(length: Int): Array[Byte] =
    Array(
      (length & 0xff).toByte,
      ((length >>> 8) & 0xff).toByte,
      ((length >>> 16) & 0xff).toByte,
      ((length >>> 24) & 0xff).toByte,
    )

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

  @tailrec
  private def findBuildSbt(dir: Path): Option[Path] =
    val candidate = dir.resolve("build.sbt")
    if Files.exists(candidate) then Some(candidate)
    else
      Option(dir.getParent) match
        case Some(parent) => findBuildSbt(parent)
        case None => None

  private def withTempDir(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-compression")
    try body(dir)
    finally
      val stream = Files.walk(dir)
      try
        stream
          .sorted(java.util.Comparator.reverseOrder())
          .forEach(path => { val _ = Files.deleteIfExists(path) })
      finally stream.close()

end TestParquetCompression
