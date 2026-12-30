package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, File}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * Assignment 1033: CSV edge layouts against DuckDB `read_csv` with the same options — a UTF-8 BOM,
 * CRLF and CR endings, quoted fields with newlines and doubled quotes, empty trailing fields, a
 * missing final newline, blank lines, and header-only or empty files. Mixed LF/CRLF endings are
 * pinned Scarlet-only: DuckDB's sniffer refuses them and this DuckDB build has no `newlines`
 * option to allow them. Rows are compared as sorted contents, since DuckDB's parallel CSV scan
 * does not preserve file order. The small-buffer variants force refills, including inside a quoted
 * field.
 */
final class TestCsvReaderEdgeLayouts1033 extends AnyFlatSpec with Matchers:

  private val schema = Vector(ColumnField("a", ColumnKind.Utf8), ColumnField("b", ColumnKind.Utf8))

  private def scarlet(bytes: Array[Byte], buffer: Int): Vector[Vector[Cell]] =
    CsvReader
      .readWithBuffer(new ByteArrayInputStream(bytes), schema, 1, ',', true, None, buffer)
      .collect()
      .toVector
      .map(_.cells)

  private def duck(bytes: Array[Byte]): Vector[Vector[Cell]] =
    val file = File.createTempFile("csv1033", ".csv")
    try
      Files.write(file.toPath, bytes)
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val rs = connection
          .createStatement()
          .executeQuery(
            s"select * from read_csv('${file.getAbsolutePath}', header = true, all_varchar = true, sample_size = -1)",
          )
        def loop(): Vector[Vector[Cell]] =
          if rs.next() then
            Vector(
              if rs.getObject(1) == null then Cell.Null else Cell.Utf8(rs.getString(1)),
              if rs.getObject(2) == null then Cell.Null else Cell.Utf8(rs.getString(2)),
            ) +: loop()
          else Vector.empty
        loop()
      finally connection.close()
    finally file.delete()

  private def agree(text: String, buffer: Int = 65536): Unit =
    val bytes = text.getBytes(StandardCharsets.UTF_8)
    scarlet(bytes, buffer).sortBy(_.mkString) shouldBe duck(bytes).sortBy(_.mkString)

  private def rows(text: String, buffer: Int = 65536): Vector[Vector[Cell]] =
    scarlet(text.getBytes(StandardCharsets.UTF_8), buffer)

  "the CSV reader" should "skip a UTF-8 BOM before the header" in {
    agree("\uFEFFa,b\n1,x\n2,y\n")
    agree("\uFEFFa,b\n1,x\n2,y\n", 16)
  }

  it should "read CRLF and CR line endings" in {
    agree("a,b\r\n1,x\r\n2,y\r\n")
    agree("a,b\r\n1,x\r\n2,y\r\n", 16)
    agree("a,b\r1,x\r2,y\r")
  }

  it should "read mixed LF and CRLF endings" in {
    rows("a,b\n1,x\r\n2,y\n3,z\r\n") shouldBe Vector(
      Vector(Cell.Utf8("1"), Cell.Utf8("x")),
      Vector(Cell.Utf8("2"), Cell.Utf8("y")),
      Vector(Cell.Utf8("3"), Cell.Utf8("z")),
    )
  }

  it should "keep quoted newlines and doubled quotes inside one field" in {
    agree("a,b\n\"1\nx\",y\n2,z\n")
    agree("a,b\n\"1\nx\",y\n2,z\n", 16)
    agree("a,b\n\"say \"\"hi\"\"\",y\n2,z\n")
    agree("a,b\r\n\"1\r\nx\",y\r\n2,z\r\n")
  }

  it should "read empty trailing fields as nulls" in {
    agree("a,b\n1,\n,2\n,\n")
    agree("a,b\n1,\n")
    agree("a,b\n\"\",y\n1,\n")
  }

  it should "read a missing final newline" in {
    agree("a,b\n1,x\n2,y")
    agree("a,b\n1,x\n2,\"y\"")
    rows("a,b") shouldBe Vector.empty[Vector[Cell]]
  }

  it should "produce no rows for header-only and empty files" in {
    agree("a,b\n")
    agree("a,b")
    agree("")
  }

  it should "skip blank lines" in {
    agree("a,b\n1,x\n\n2,y\n")
    agree("a,b\n1,x\n\n")
  }

  it should "keep spaces and quote-after-space fields as DuckDB reads them" in {
    agree("a,b\n 1, x \n")
    agree("a,b\n \"1\",x\n")
  }
