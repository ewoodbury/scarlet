package com.ewoodbury.scarlet.parquet

import java.io.RandomAccessFile
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{ParquetFormat, ParquetMeta, ThriftReader}

/**
 * Dictionary pages from [[ParquetWriter]]: low-cardinality strings, integers, and decimals round
 * trip with nulls, empty strings, and multi-byte UTF-8 across row groups; the page headers name
 * `RLE_DICTIONARY`; a column of distinct strings stays PLAIN; and a repetitive string column is
 * substantially smaller than its PLAIN payload. DuckDB reads the dictionary file back.
 */
class TestParquetDictionaryWriter extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val names = Array("ada", "", "caf\u00e9", "\uD83D\uDE00")

  "a low-cardinality column" should "round-trip dictionary pages across row groups" in {
    val n = 120
    val nameValues = Array.tabulate(n)(i => names(i % names.length))
    val namePresent = Array.tabulate(n)(i => i % 11 != 0)
    val ids = Array.tabulate(n)(i => i % 3 - 1)
    val idPresent = Array.tabulate(n)(i => i % 13 != 0)
    val big = Array.tabulate(n)(i => if i % 2 == 0 then -5L else 9L)
    val amounts = Array.tabulate(n)(i => (i % 4).toLong * 100L)
    val schema = Vector(
      ColumnField("name", ColumnKind.Utf8),
      ColumnField("id", ColumnKind.Int32),
      ColumnField("big", ColumnKind.Int64),
      ColumnField("amt", ColumnKind.Decimal(9, 2)),
    )
    val data = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableStrings("name", nameValues, namePresent),
        WideInput.nullableInts("id", ids, idPresent),
        WideInput.longs("big", big),
        WideInput.decimals("amt", 9, 2, amounts),
      ),
      1,
    )
    withTempPath { path =>
      ParquetWriter.write(data, path, rowGroupRows = 40)
      val cells = cellsOf(ParquetReader.read(path, schema))
      cells.length shouldBe n
      val matches = cells.zipWithIndex.forall { (row, i) =>
        row == Vector(
          if namePresent(i) then Cell.Utf8(nameValues(i)) else Cell.Null,
          if idPresent(i) then Cell.Int32(ids(i)) else Cell.Null,
          Cell.Int64(big(i)),
          Cell.Decimal(9, 2, amounts(i)),
        )
      }
      matches shouldBe true
      val groups = rowGroups(path)
      groups.length shouldBe 3
      groups.foreach { chunks =>
        chunks.length shouldBe 4
        chunks.foreach { chunk =>
          chunk.dictionaryPageOffset.isDefined shouldBe true
          val dictHeader = headerAt(path, chunk.dictionaryPageOffset.getOrElse(0L))
          dictHeader.pageType shouldBe ParquetFormat.DictionaryPage
          dictHeader.numValues should be > 0
          val dataHeader = headerAt(path, chunk.dataPageOffset)
          dataHeader.pageType shouldBe ParquetFormat.DataPage
          dataHeader.encoding shouldBe ParquetFormat.RleDictionary
          dataHeader.numValues shouldBe 40
        }
      }
    }
  }

  it should "keep dictionary pages readable under Snappy" in {
    val n = 80
    val nameValues = Array.tabulate(n)(i => names(i % names.length))
    val present = Array.fill(n)(true)
    val schema = Vector(ColumnField("name", ColumnKind.Utf8))
    val data = DatasetPlans.ofColumns(
      Vector(WideInput.nullableStrings("name", nameValues, present)),
      1,
    )
    withTempPath { path =>
      ParquetWriter.write(data, path, rowGroupRows = 40, compression = ParquetCompression.Snappy)
      val cells = cellsOf(ParquetReader.read(path, schema))
      cells.length shouldBe n
      val matches = cells.zip(nameValues).forall { (row, name) =>
        row == Vector(Cell.Utf8(name))
      }
      matches shouldBe true
      rowGroups(path).foreach { chunks =>
        chunks.foreach { chunk =>
          chunk.codec shouldBe ParquetFormat.Snappy
          chunk.dictionaryPageOffset.isDefined shouldBe true
        }
      }
    }
  }

  "a high-cardinality string column" should "stay PLAIN and round-trip" in {
    val n = 300
    val values = Array.tabulate(n)(i => s"distinct-$i-value")
    val present = Array.fill(n)(true)
    val schema = Vector(ColumnField("name", ColumnKind.Utf8))
    val data = DatasetPlans.ofColumns(
      Vector(WideInput.nullableStrings("name", values, present)),
      1,
    )
    withTempPath { path =>
      ParquetWriter.write(data, path)
      val chunks = rowGroups(path).flatten
      chunks.length shouldBe 1
      chunks.foreach { chunk =>
        chunk.dictionaryPageOffset.isDefined shouldBe false
        val dataHeader = headerAt(path, chunk.dataPageOffset)
        dataHeader.encoding shouldBe ParquetFormat.Plain
      }
      val cells = cellsOf(ParquetReader.read(path, schema))
      cells.length shouldBe n
      val matches = cells.zip(values).forall { (row, name) =>
        row == Vector(Cell.Utf8(name))
      }
      matches shouldBe true
    }
  }

  "an all-present repetitive string column" should "round-trip dictionary strings" in {
    val n = 80
    val words = Array("red", "", "caf\u00e9", "\uD83D\uDE00")
    val values = Array.tabulate(n)(i => words(i % words.length))
    val schema = Vector(ColumnField("name", ColumnKind.Utf8))
    val data = DatasetPlans.ofColumns(Vector(WideInput.strings("name", values)), 1)
    withTempPath { path =>
      ParquetWriter.write(data, path, rowGroupRows = 40)
      rowGroups(path).foreach { chunks =>
        chunks.foreach(_.dictionaryPageOffset.isDefined shouldBe true)
      }
      val cells = cellsOf(ParquetReader.read(path, schema))
      cells.length shouldBe n
      val matches = cells.zip(values).forall((row, name) => row == Vector(Cell.Utf8(name)))
      matches shouldBe true
    }
  }

  "a repetitive string column" should "be substantially smaller than its PLAIN payload" in {
    val n = 100000
    val words = Array("red", "blue", "green", "gold", "", "caf\u00e9", "north", "south")
    val values = Array.tabulate(n)(i => words(i % words.length))
    val present = Array.tabulate(n)(i => i % 17 != 0)
    val plainBytes = values.indices.foldLeft(0L) { (acc, i) =>
      if present(i) then acc + 4L + values(i).getBytes(StandardCharsets.UTF_8).length.toLong
      else acc
    }
    val schema = Vector(ColumnField("name", ColumnKind.Utf8))
    val data = DatasetPlans.ofColumns(
      Vector(WideInput.nullableStrings("name", values, present)),
      1,
    )
    withTempPath { path =>
      ParquetWriter.write(data, path, rowGroupRows = 20000)
      val fileBytes = Files.size(path)
      // The file also carries row-group headers and definition levels, so the bound is the
      // PLAIN value bytes alone. A dictionary file under half of that is the size win.
      fileBytes should be < plainBytes / 2
      val cells = cellsOf(ParquetReader.read(path, schema))
      cells.length shouldBe n
      val sample = Vector(0, 1, 16, 17, n - 1)
      val matches = sample.forall { i =>
        val expected = if present(i) then Cell.Utf8(values(i)) else Cell.Null
        cells.lift(i).contains(Vector(expected))
      }
      matches shouldBe true
      rowGroups(path).foreach { chunks =>
        chunks.foreach(_.dictionaryPageOffset.isDefined shouldBe true)
      }
    }
  }

  "DuckDB" should "read a Scarlet dictionary file" in {
    val n = 120
    val nameValues = Array.tabulate(n)(i => names(i % names.length))
    val present = Array.tabulate(n)(i => i % 11 != 0)
    val presentCount = present.count(identity)
    val data = DatasetPlans.ofColumns(
      Vector(WideInput.nullableStrings("name", nameValues, present)),
      1,
    )
    withTempPath { path =>
      ParquetWriter.write(data, path, rowGroupRows = 40)
      val rendered = path.toString.replace("'", "''")
      val counts = query(
        s"""SELECT count(*)::VARCHAR, count(name)::VARCHAR
           |FROM read_parquet('$rendered')""".stripMargin,
      )
      counts shouldBe Vector(Vector(Some(n.toString), Some(presentCount.toString)))
      val encodings = query(
        s"""SELECT encodings FROM parquet_metadata('$rendered')
           |WHERE path_in_schema = 'name'""".stripMargin,
      )
      encodings.flatten.flatten.foreach(found => found should include("DICTIONARY"))
    }
  }

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  private def rowGroups(path: Path): Vector[Vector[ParquetMeta.ColumnChunkMeta]] =
    val file = new RandomAccessFile(path.toFile, "r")
    try ParquetMeta.readFooter(file).rowGroups.map(_.chunks)
    finally file.close()

  private def headerAt(path: Path, offset: Long): ParquetMeta.PageHeaderInfo =
    val file = new RandomAccessFile(path.toFile, "r")
    try
      file.seek(offset)
      val window = new Array[Byte](4096)
      val n = file.read(window)
      if n <= 0 then throw new IllegalArgumentException(s"no page header at $offset")
      ParquetMeta.parsePageHeader(new ThriftReader(java.util.Arrays.copyOf(window, n)))
    finally file.close()

  private def query(sql: String): Vector[Vector[Option[String]]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val result = statement.executeQuery(sql)
        try
          val columns = result.getMetaData.getColumnCount
          def readRow: Vector[Option[String]] =
            Vector.tabulate(columns)(index => Option(result.getString(index + 1)))
          def loop(acc: Vector[Vector[Option[String]]]): Vector[Vector[Option[String]]] =
            if result.next() then loop(acc :+ readRow) else acc
          loop(Vector.empty)
        finally result.close()
      finally statement.close()
    finally connection.close()

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-dict-writer")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

end TestParquetDictionaryWriter
