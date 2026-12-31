package com.ewoodbury.scarlet.parquet

import java.io.RandomAccessFile
import java.nio.file.{Files, Path, StandardCopyOption}
import java.util.concurrent.TimeUnit

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.parquet.internal.{FileState, ParquetMeta, ParquetReaderInternal}

/** One file's footer is parsed once, and a replaced file is never read with the old footer. */
class TestFooterCache extends AnyFlatSpec with Matchers:

  private val schema = Vector(ColumnField("v", ColumnKind.Int64))

  private def write(path: Path, values: Array[Long]): Unit =
    ParquetWriter.write(Dataset.fromColumns(Vector(Column.int64("v", values))), path)

  private def footer(path: Path): ParquetMeta.FileMeta =
    val file = new RandomAccessFile(path.toFile, "r")
    try ParquetMeta.readFooter(file)
    finally file.close()

  private def rows(path: Path): List[Cell] =
    Dataset.fromSource(ParquetReader.source(path, schema)).collect().toList.flatMap(_.cells)

  "readFooter" should "return the same metadata for the same bytes" in {
    val path = Files.createTempFile("scarlet-footer", ".parquet")
    try
      write(path, Array(1L, 2L, 3L))
      footer(path) should be theSameInstanceAs footer(path)
    finally
      val _ = Files.deleteIfExists(path)
  }

  it should "follow a file replaced by one of the same size and time" in {
    val path = Files.createTempFile("scarlet-footer", ".parquet")
    val other = Files.createTempFile("scarlet-footer", ".parquet")
    try
      write(path, Array.tabulate(5000)(i => i.toLong))
      write(other, Array.tabulate(5000)(i => i.toLong + 7L))
      rows(path) shouldBe List.tabulate(5000)(i => Cell.Int64(i.toLong))
      val time = Files.getLastModifiedTime(path)
      val _ = Files.move(other, path, StandardCopyOption.REPLACE_EXISTING)
      val _ = Files.setLastModifiedTime(path, time)
      rows(path) shouldBe List.tabulate(5000)(i => Cell.Int64(i.toLong + 7L))
    finally
      val _ = Files.deleteIfExists(path)
      val _ = Files.deleteIfExists(other)
  }

  "a table" should "follow a file that changes after a query kept its footer" in {
    val size = 5000
    def values(first: Long): Array[Long] = Array.tabulate(size)(i => i.toLong + first)
    def cells(first: Long): List[Cell] = values(first).toList.map(Cell.Int64(_))
    val renamed = Files.createTempFile("scarlet-footer", ".parquet")
    val inPlace = Files.createTempFile("scarlet-footer", ".parquet")
    val other = Files.createTempFile("scarlet-footer", ".parquet")
    try
      Vector(renamed, inPlace).foreach(write(_, values(0L)))
      write(other, values(7L))
      Files.size(other) shouldBe Files.size(renamed)
      val tables = Vector(renamed, inPlace).map(new ParquetReaderInternal.ParquetTable(_, schema))
      def read(table: ParquetReaderInternal.ParquetTable): List[Cell] =
        Dataset.fromSource(table).collect().toList.flatMap(_.cells)
      val fresh = tables.map(_.footer)
      TimeUnit.MILLISECONDS.sleep(FileState.SettleMillis + 200L)
      tables.map(read) shouldBe Vector(cells(0L), cells(0L))
      val settled = tables.map(_.footer)
      settled shouldBe fresh
      tables.zip(settled).foreach((table, found) => table.footer should be theSameInstanceAs found)
      val times = Vector(renamed, inPlace).map(Files.getLastModifiedTime(_))
      val _ = Files.write(inPlace, Files.readAllBytes(other))
      val _ = Files.move(other, renamed, StandardCopyOption.REPLACE_EXISTING)
      Vector(renamed, inPlace).zip(times).foreach { (path, time) =>
        val _ = Files.setLastModifiedTime(path, time)
      }
      tables.map(read) shouldBe Vector(cells(7L), cells(7L))
      tables.zip(settled).foreach((table, old) => table.footer should not be old)
      Files.delete(renamed)
      tables.take(1).foreach(table => an[Exception] should be thrownBy read(table))
    finally Vector(renamed, inPlace, other).foreach(path => Files.deleteIfExists(path))
  }
