package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, File}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * Assignment 983: CSV quoting, line endings and header edges, compared with DuckDB's `read_csv`
 * (all columns as text, rows ordered) through `CsvReader.readWithBuffer`, whole-file and with a
 * 16-byte buffer that forces refills inside quoted fields. A quote after only spaces opens the
 * field (the spaces are dropped), matching DuckDB; a quote after other content, or after a tab,
 * stays literal. Duplicate or empty header names and a trailing delimiter are refused by name, as
 * recorded in the assignment's `## Results`.
 */
final class TestCsvQuotingLineEndings983 extends AnyFlatSpec with Matchers:

  private val schema = Vector(ColumnField("a", ColumnKind.Utf8), ColumnField("b", ColumnKind.Utf8))

  private def scarlet(bytes: Array[Byte], buffer: Int = 65536): List[Vector[Cell]] =
    val in = new ByteArrayInputStream(bytes)
    CsvReader.readWithBuffer(in, schema, 1, ',', true, None, buffer).collect().toList.map(_.cells)

  private def duck(bytes: Array[Byte]): List[Vector[Cell]] =
    val file = File.createTempFile("csv983", ".csv")
    try
      Files.write(file.toPath, bytes)
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        val rs = statement.executeQuery(
          s"select * from read_csv('${file.getAbsolutePath}', header = true, " +
            "all_varchar = true, sample_size = -1) order by 1, 2",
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

  private def agree(bytes: Array[Byte], buffer: Int = 65536): Unit =
    // DuckDB's parallel CSV scan does not preserve file order, so contents are compared sorted;
    // Scarlet's own file order is pinned directly below.
    scarlet(bytes, buffer).sortBy(_.toString) shouldBe duck(bytes).sortBy(_.toString)

  private def b(text: String): Array[Byte] = text.getBytes(StandardCharsets.UTF_8)

  private def refused(bytes: Array[Byte], message: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy scarlet(bytes)
    thrown.getMessage should include(message)

  "file order" should "be preserved by Scarlet" in {
    scarlet(b("a,b\n2,y\n1,x\n")) shouldBe List(
      Vector(Cell.Utf8("2"), Cell.Utf8("y")),
      Vector(Cell.Utf8("1"), Cell.Utf8("x")),
    )
  }

  "line endings" should "agree with DuckDB" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree(b("a,b\n1,x\n2,y\n"))
    agree(b("a,b\r\n1,x\r\n2,y\r\n"))
    agree(b("a,b\n1,x\n2,y"))
    agree(b("a,b\r1,x\r2,y\r"))
    agree(b("a,b\n\n1,x\n"))
    agree(b("a,b\n"))
  }

  "quoting" should "agree with DuckDB" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree(b("a,b\n\"1,5\",x\n"))
    agree(b("a,b\n\"say \"\"hi\"\"\",x\n"))
    agree(b("a,b\n\"line1\nline2\",x\n"))
    agree(b("a,b\r\n\"line1\r\nline2\",x\r\n"))
    agree(b("a,b\n1\"x,y\n"))
    agree(b("a,b\n \"x\",y\n"))
    agree(b("a,b\n\t\"x\",y\n"))
    agree(b("a,b\n\"\",x\n,y\n"))
    agree(Array[Byte](0xef.toByte, 0xbb.toByte, 0xbf.toByte) ++ b("a,b\n1,x\n"))
  }

  "a small parse buffer" should "agree with DuckDB, refilling inside quoted fields" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree(b("a,b\n\"aaaaaaaaaaaaaaaaaaaa\",bbbbbbbbbbbbbbbbbbbb\n"), 16)
    agree(b("a,b\r\n\"line1\r\nline2\",x\r\n"), 16)
    agree(b("a,b\n\"say \"\"hi\"\"\",x\n"), 16)
  }

  "header edges" should "be refused by name" in {
    refused(b("a,a\n1,x\n2,y\n"), "header name 2 is 'a'")
    refused(b(",b\n1,x\n"), "header name 1 is ''")
    refused(b("a,b\n1,x,\n"), "record has more than 2 fields")
  }
