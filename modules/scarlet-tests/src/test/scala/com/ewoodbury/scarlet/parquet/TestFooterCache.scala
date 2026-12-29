package com.ewoodbury.scarlet.parquet

import java.io.RandomAccessFile
import java.nio.file.{Files, Path, StandardCopyOption}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.parquet.internal.ParquetMeta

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
