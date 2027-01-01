package com.ewoodbury.scarlet.io

import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters.*

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}

/**
 * 1552: repeated reads must not leave the process holding a file descriptor for the test's own
 * files. Counting only `/proc/self/fd` entries that point at the file under test, so other suites
 * running in parallel cannot make this flaky.
 */
final class TestResourceLeaks1552 extends AnyFunSuite with Matchers:

  private def openFdsFor(path: Path): Int =
    val fdDir = Path.of("/proc/self/fd")
    if !Files.isDirectory(fdDir) then -1
    else
      val stream = Files.list(fdDir)
      try
        stream
          .iterator()
          .asScala
          .count { entry =>
            try Files.readSymbolicLink(fdDir.resolve(entry.getFileName)) == path
            catch case _: java.io.IOException => false
          }
      finally stream.close()

  test("repeated CSV reads do not leak file descriptors") {
    val path = Files.createTempFile("leaks1552", ".csv")
    try
      Files.writeString(path, "id,name\n1,one\n2,two\n")
      val schema = Vector(
        ColumnField("id", ColumnKind.Int32),
        ColumnField("name", ColumnKind.Utf8),
      )
      for _ <- 1 to 20 do
        val _ = CsvReader.read(path, schema).collect()
      openFdsFor(path) shouldBe 0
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
      openFdsFor(path) shouldBe 0
      for _ <- 1 to 20 do
        val _ = ParquetReader.read(path, schema).collect()
      openFdsFor(path) shouldBe 0
    finally Files.deleteIfExists(path)
  }
