package com.ewoodbury.scarlet.parquet

import java.io.RandomAccessFile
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
  ParquetMeta,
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
