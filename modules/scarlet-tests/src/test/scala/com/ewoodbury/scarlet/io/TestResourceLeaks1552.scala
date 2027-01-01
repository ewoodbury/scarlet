package com.ewoodbury.scarlet.io

import java.nio.file.{Files, Path}

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}

/** 1552: repeated reads must not accumulate open file descriptors or live threads. */
final class TestResourceLeaks1552 extends AnyFunSuite with Matchers:

  private def openFds: Int =
    val fdDir = Path.of("/proc/self/fd")
    if Files.isDirectory(fdDir) then
      val stream = Files.list(fdDir)
      try stream.count().toInt finally stream.close()
    else -1

  test("repeated CSV reads do not leak file descriptors") {
    val path = Files.createTempFile("leaks1552", ".csv")
    try
      Files.writeString(path, "id,name\n1,one\n2,two\n")
      val schema = Vector(ColumnField("id", ColumnKind.Int32), ColumnField("name", ColumnKind.Utf8))
      val before = openFds
      for _ <- 1 to 20 do
        val _ = CsvReader.read(path, schema).collect()
      openFds should be <= before + 1
    finally Files.deleteIfExists(path)
  }

  test("repeated parquet writes and reads do not leak file descriptors") {
    val path = Files.createTempFile("leaks1552", ".parquet")
    try
      val collection = Dataset.fromColumns(
        Vector(
          Column.nullableInt32("id", Array(1, 2), Array(true, true)),
          Column.nullableUtf8("name", Array("one", "two"), Array(true, true)),
        ),
      )
      val schema = Vector(
        ColumnField("id", ColumnKind.Int32),
        ColumnField("name", ColumnKind.Utf8),
      )
      ParquetWriter.write(collection, path)
      val before = openFds
      val threadsBefore = Thread.activeCount()
      for _ <- 1 to 20 do
        val _ = ParquetReader.read(path, schema).collect()
      openFds should be <= before + 1
      Thread.activeCount() should be <= threadsBefore + 2
    finally Files.deleteIfExists(path)
  }
