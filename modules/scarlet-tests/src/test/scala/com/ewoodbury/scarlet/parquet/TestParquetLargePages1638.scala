package com.ewoodbury.scarlet.parquet

import java.io.{ByteArrayOutputStream, RandomAccessFile}
import java.nio.file.{Files, Path}
import java.sql.DriverManager

import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{
  ParquetCompressionCodecs,
  ParquetFileReader,
  ParquetFormat,
  ParquetMeta,
  Thrift,
  ThriftStruct,
}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1638: a Parquet page larger than 64 MiB is read. DuckDB writes one for a wide fixed
 * column and one for long texts. A header past what an `Array[Byte]` can hold is refused by name,
 * and a page that does not fit the query memory limit fails with that limit rather than
 * `OutOfMemoryError`.
 */
final class TestParquetLargePages1638 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val fixedRows = 8400000
  private val textRows = 9000
  private val textBody = 8000

  "a page above 64 MiB" should "read a DuckDB fixed column and a DuckDB text column" in {
    withDuck("fixed.parquet", fixedCopy()) { path =>
      pageOver64(path) shouldBe true
      countWhere(path, fixedSchema, s"n > ${fixedRows - 400000}") shouldBe 399999L
    }
    withDuck("text.parquet", textCopy()) { path =>
      pageOver64(path) shouldBe true
      countWhere(path, textSchema, s"char_length(s) > $textBody") shouldBe textRows.toLong
    }
  }

  it should "name the array limit instead of allocating a header past it" in {
    val thrown = intercept[IllegalArgumentException] {
      ParquetCompressionCodecs.requirePageSize(Int.MaxValue, "uncompressed", "row group 0")
    }
    thrown.getMessage should include(
      s"the limit is ${ParquetCompressionCodecs.MaxArrayBytes} bytes",
    )
  }

  it should "name the memory limit when a large page does not fit" in {
    withDuck("fixed.parquet", fixedCopy()) { path =>
      val thrown = intercept[MemoryLimitExceededException] {
        QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1024L))) {
          val _ = countWhere(path, fixedSchema, s"n > ${fixedRows - 400000}")
        }
      }
      thrown.limitBytes shouldBe 1024L
      thrown.getMessage should include("limit is 1024 bytes")
    }
  }

  it should "write long texts as a page the reader accepts" in {
    val dir = Files.createTempDirectory("scarlet-pages-1638-writer")
    val path = dir.resolve("written.parquet")
    try
      val body = "x" * textBody
      val values = Array.tabulate(textRows)(i => s"$i$body")
      ParquetWriter.write(
        Dataset.fromColumns(Vector(Column.utf8("s", values))),
        path,
      )
      pageOver64(path) shouldBe true
      countWhere(path, textSchema, s"char_length(s) > $textBody") shouldBe textRows.toLong
    finally deleteTree(dir)
  }

  "a damaged page header" should "refuse a compressed size past the column chunk" in {
    val path = Files.createTempFile("scarlet-1638-damaged", ".parquet")
    try
      Files.write(path, damagedPage())
      val failure = intercept[IllegalArgumentException] {
        val _ = ParquetReader.read(path, Vector(ColumnField("id", ColumnKind.Int32))).collect()
      }
      failure.getMessage should include("the file ends inside a page")
    finally
      val _ = Files.deleteIfExists(path)
  }

  /**
   * One integer page whose header claims 8,000,000 compressed bytes. The chunk is only the header
   * plus four bytes.
   */
  private def damagedPage(): Array[Byte] =
    val payload = new Array[Byte](4)
    val header = lyingHeader(payload.length, 8000000)
    val chunk = header.length + payload.length
    val footer = damagedFooter(chunk)
    val out = ByteArrayOutputStream()
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    out.write(header)
    out.write(payload)
    out.write(footer)
    out.write(littleEndianLength(footer.length))
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    out.toByteArray

  private def lyingHeader(uncompressedSize: Int, compressedSize: Int): Array[Byte] =
    val header = ThriftStruct(ByteArrayOutputStream())
    header.intField(1, ParquetFormat.DataPage.toLong)
    header.intField(2, uncompressedSize.toLong)
    header.intField(3, compressedSize.toLong)
    header.structField(5) { data =>
      data.intField(1, 1L)
      data.intField(2, ParquetFormat.Plain.toLong)
      data.intField(3, ParquetFormat.Rle.toLong)
      data.intField(4, ParquetFormat.Rle.toLong)
    }
    header.stop()
    header.bytes

  private def damagedFooter(chunk: Int): Array[Byte] =
    val meta = ThriftStruct(ByteArrayOutputStream())
    meta.intField(1, 1L)
    meta.listHeader(2, 2, Thrift.StructType)
    meta.listStruct { root =>
      root.textField(4, "schema")
      root.intField(5, 1L)
    }
    meta.listStruct { element =>
      element.intField(1, ParquetFormat.TypeInt32.toLong)
      element.intField(3, ParquetFormat.RepetitionRequired.toLong)
      element.textField(4, "id")
    }
    meta.longField(3, 1L)
    meta.listHeader(4, 1, Thrift.StructType)
    meta.listStruct { rowGroup =>
      rowGroup.listHeader(1, 1, Thrift.StructType)
      rowGroup.listStruct { columnChunk =>
        columnChunk.longField(2, 4L)
        columnChunk.structField(3) { metaData =>
          metaData.intField(1, ParquetFormat.TypeInt32.toLong)
          metaData.listHeader(2, 1, Thrift.I32)
          metaData.intElement(ParquetFormat.Plain.toLong)
          metaData.listHeader(3, 1, Thrift.Binary)
          metaData.stringElement("id")
          metaData.intField(4, 0L)
          metaData.longField(5, 1L)
          metaData.longField(6, chunk.toLong)
          metaData.longField(7, chunk.toLong)
          metaData.longField(9, 4L)
        }
      }
      rowGroup.longField(2, chunk.toLong)
      rowGroup.longField(3, 1L)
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

  private val fixedSchema = Vector(ColumnField("n", ColumnKind.Int64))
  private val textSchema = Vector(ColumnField("s", ColumnKind.Utf8))

  private def fixedCopy(): String =
    s"""COPY (
       |  SELECT i AS n FROM range($fixedRows) t(i)
       |) TO '%s' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE $fixedRows)""".stripMargin

  private def textCopy(): String =
    s"""COPY (
       |  SELECT printf('%08d', i) || repeat('x', $textBody) AS s FROM range($textRows) t(i)
       |) TO '%s' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE $textRows,
       |           DICTIONARY_SIZE_LIMIT 0)""".stripMargin

  private def withDuck(name: String, copy: String)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-pages-1638")
    val path = dir.resolve(name)
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val _ = statement.execute(copy.replace("%s", path.toString))
      finally statement.close()
      body(path)
    finally
      connection.close()
      deleteTree(dir)

  private def countWhere(path: Path, schema: Vector[ColumnField], where: String): Long =
    Sql.run(
      s"select count(*) from t where $where",
      Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema))),
    ) match
      case QueryResult.Rows(rows) =>
        rows.collect().toList.flatMap(_.cells.lift(0)).collect { case Cell.Int64(n) => n } match
          case count :: Nil => count
          case _ => fail(s"count returned no integer for $where")
      case QueryResult.Value(Some(value), _) => value
      case other => fail(s"unexpected count result $other")

  /** True when some page header advertises more uncompressed bytes than the old 64 MiB cap. */
  private def pageOver64(path: Path): Boolean =
    val file = new RandomAccessFile(path.toFile, "r")
    try
      val meta = ParquetMeta.readFooter(file)
      val reader = new ParquetFileReader(path, file, meta)
      meta.rowGroups.exists { group =>
        group.chunks.exists { chunk =>
          val start = chunk.dictionaryPageOffset.getOrElse(chunk.dataPageOffset)
          val end = reader.chunkEndOf(start, chunk)
          def over(offset: Long): Boolean =
            if offset >= end then false
            else
              val header = reader.readHeader(offset, end, "page")
              val next = offset + header.headerBytes + header.compressedSize.toLong
              header.uncompressedSize > ParquetCompressionCodecs.MaxPageBytes ||
              (next > offset && over(next))
          over(start)
        }
      }
    finally file.close()

  private def deleteTree(dir: Path): Unit =
    val paths = Files.walk(dir)
    try paths.iterator().asScala.toList.reverse.foreach(path => Files.deleteIfExists(path))
    finally paths.close()
