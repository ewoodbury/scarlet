package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, File}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * Assignment 1170: quoted fields at the edges — quotes after text, doubled quotes, a quoted field
 * at end of file, empty quoted versus unquoted fields, and other delimiters — compared with
 * DuckDB's `read_csv` (all columns as text, rows sorted). Text after a closing quote and
 * unterminated quoted fields are refused by name, as deliberate strictness; DuckDB reads them
 * loosely. File order is pinned Scarlet-side since DuckDB's parallel scan does not preserve it.
 */
final class TestCsvReaderQuotedFields1170 extends AnyFlatSpec with Matchers:

  private val schema = Vector(ColumnField("a", ColumnKind.Utf8), ColumnField("b", ColumnKind.Utf8))

  private def scarlet(bytes: Array[Byte], delim: Char): List[Vector[Cell]] =
    val in = new ByteArrayInputStream(bytes)
    CsvReader.readWithBuffer(in, schema, 1, delim, true, None, 65536).collect().toList.map(_.cells)

  private def duck(bytes: Array[Byte], delim: Char): List[Vector[Cell]] =
    val file = File.createTempFile("csv1170", ".csv")
    try
      Files.write(file.toPath, bytes)
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val rs = connection
          .createStatement()
          .executeQuery(
            s"select * from read_csv('${file.getAbsolutePath}', header = true, " +
              s"all_varchar = true, sample_size = -1, delim = '$delim') order by 1, 2",
          )
        def loop(): List[Vector[Cell]] =
          if rs.next() then
            Vector(
              if rs.getObject(1) == null then Cell.Null else Cell.Utf8(rs.getString(1)),
              if rs.getObject(2) == null then Cell.Null else Cell.Utf8(rs.getString(2)),
            ) :: loop()
          else List.empty
        loop().reverse
      finally connection.close()
    finally file.delete()

  private def agree(bytes: Array[Byte], delim: Char): Unit =
    scarlet(bytes, delim).sortBy(_.toString) shouldBe duck(bytes, delim).sortBy(_.toString)

  private def b(text: String): Array[Byte] = text.getBytes(StandardCharsets.UTF_8)

  private def refused(bytes: Array[Byte], message: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy scarlet(bytes, ',')
    thrown.getMessage should include(message)

  "quoted fields" should "agree with DuckDB" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree(b("a,b\nx\"y,z\n"), ',')
    agree(b("a,b\n\"\"\"\",z\n"), ',')
    agree(b("a,b\n\"\"\"\"\"\",z\n"), ',')
    agree(b("a,b\n\"xy\",\"zw\""), ',')
    agree(b("a,b\n\"\", \n"), ',')
    agree(b("a,b\n\"a,\"\"b\",z\n"), ',')
    agree(b("a,b\r\n\"1\r\n,2\",x\r\n"), ',')
    agree(b("a,b\n\"1\",\"2\"\n\"3\",\"4\"\n"), ',')
    agree(b("a;b\n\"1;5\";x\n"), ';')
  }

  it should "preserve file order" in {
    scarlet(b("a,b\n\"1\",\"2\"\n\"3\",\"4\"\n"), ',') shouldBe List(
      Vector(Cell.Utf8("1"), Cell.Utf8("2")),
      Vector(Cell.Utf8("3"), Cell.Utf8("4")),
    )
  }

  "loose quoting" should "be refused by name" in {
    refused(b("a,b\n\"x\"y,z\n"), "unexpected text after the closing quote")
    refused(b("a,b\n\"x\" ,z\n"), "unexpected text after the closing quote")
    refused(b("a,b\n\"x\" y,z\n"), "unexpected text after the closing quote")
    refused(b("a,b\n\"xy,z\n"), "unterminated quoted field")
    refused(b("a,b\n\"xy"), "unterminated quoted field")
  }
