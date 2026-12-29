package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, File}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * Assignment 1130: CSV UTF-8 BOM, CRLF and mixed line endings, a missing final newline and a
 * trailing delimiter, compared with DuckDB's `read_csv` where DuckDB can read the file. Mixed line
 * endings read fine in Scarlet but DuckDB's sniffer rejects them, so those pin Scarlet's file
 * order directly. A single BOM before the header is stripped in both engines; a second BOM is
 * refused by name. A trailing delimiter on a data row is refused by name, while a trailing
 * delimiter leaving an empty last field reads as NULL in both. BOM bytes inside data are kept as
 * U+FEFF in both. CRLF, a missing final newline and a single BOM are also covered by 983; here
 * they combine (BOM + CRLF, BOM + typed schema, BOM at a small buffer) and meet the cases 983 did
 * not pin.
 */
final class TestCsvBomLineEndings1130 extends AnyFlatSpec with Matchers:

  private val bom = Array[Byte](0xef.toByte, 0xbb.toByte, 0xbf.toByte)

  private val textSchema =
    Vector(ColumnField("a", ColumnKind.Utf8), ColumnField("b", ColumnKind.Utf8))

  private val typedSchema =
    Vector(ColumnField("n", ColumnKind.Int32), ColumnField("s", ColumnKind.Utf8))

  private def scarlet(
      bytes: Array[Byte],
      sch: Vector[ColumnField],
      buffer: Int,
  ): List[Vector[Cell]] =
    val in = new ByteArrayInputStream(bytes)
    CsvReader.readWithBuffer(in, sch, 1, ',', true, None, buffer).collect().toList.map(_.cells)

  private def duck(bytes: Array[Byte], typed: Boolean): List[Vector[Cell]] =
    val file = File.createTempFile("csv1130", ".csv")
    try
      Files.write(file.toPath, bytes)
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        val sql =
          if typed then
            s"select * from read_csv('${file.getAbsolutePath}', header = true, columns = {'n': 'INTEGER', 's': 'VARCHAR'}, sample_size = -1) order by 1, 2"
          else
            s"select * from read_csv('${file.getAbsolutePath}', header = true, all_varchar = true, sample_size = -1) order by 1, 2"
        val rs = statement.executeQuery(sql)
        def loop(): List[Vector[Cell]] =
          if rs.next() then
            val first =
              if rs.getObject(1) == null then Cell.Null
              else if typed then Cell.Int32(rs.getInt(1))
              else Cell.Utf8(rs.getString(1))
            val second =
              if rs.getObject(2) == null then Cell.Null else Cell.Utf8(rs.getString(2))
            Vector(first, second) :: loop()
          else List.empty
        loop().reverse
      finally connection.close()
    finally file.delete()

  private def agree(
      bytes: Array[Byte],
      sch: Vector[ColumnField],
      typed: Boolean,
      buffer: Int,
  ): Unit =
    // DuckDB's parallel CSV scan does not preserve file order, so contents are compared sorted.
    scarlet(bytes, sch, buffer).sortBy(_.toString) shouldBe duck(bytes, typed).sortBy(_.toString)

  private def b(text: String): Array[Byte] = text.getBytes(StandardCharsets.UTF_8)

  private def refused(bytes: Array[Byte], sch: Vector[ColumnField], message: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy scarlet(bytes, sch, 65536)
    thrown.getMessage should include(message)

  "mixed line endings" should "keep file order in Scarlet" in {
    // DuckDB's read_csv sniffer rejects files mixing \n, \r\n and \r, so these pin Scarlet only.
    scarlet(b("a,b\n1,x\r\n2,y\r3,z\n4,w"), textSchema, 65536) shouldBe List(
      Vector(Cell.Utf8("1"), Cell.Utf8("x")),
      Vector(Cell.Utf8("2"), Cell.Utf8("y")),
      Vector(Cell.Utf8("3"), Cell.Utf8("z")),
      Vector(Cell.Utf8("4"), Cell.Utf8("w")),
    )
    scarlet(b("a,b\r\n1,x\n2,y\r\n3,z"), textSchema, 65536) shouldBe List(
      Vector(Cell.Utf8("1"), Cell.Utf8("x")),
      Vector(Cell.Utf8("2"), Cell.Utf8("y")),
      Vector(Cell.Utf8("3"), Cell.Utf8("z")),
    )
    scarlet(b("a,b\r1,x\n2,y\r\n3,z"), textSchema, 65536) shouldBe List(
      Vector(Cell.Utf8("1"), Cell.Utf8("x")),
      Vector(Cell.Utf8("2"), Cell.Utf8("y")),
      Vector(Cell.Utf8("3"), Cell.Utf8("z")),
    )
    scarlet(b("a,b\r\n\r\n1,x\r\n"), textSchema, 65536) shouldBe List(
      Vector(Cell.Utf8("1"), Cell.Utf8("x")),
    )
  }

  "a BOM before the header" should "combine with CRLF, a missing final newline and typing" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree(bom ++ b("a,b\r\n1,x\r\n2,y\r\n"), textSchema, false, 65536)
    agree(bom ++ b("a,b\n1,x"), textSchema, false, 65536)
    agree(bom ++ b("a,b\n"), textSchema, false, 65536)
    agree(bom ++ b("n,s\r\n1,x\r\n2,y\r\n"), typedSchema, true, 65536)
    agree(b("n,s\r\n1,x\r\n2,y"), typedSchema, true, 65536)
    agree(bom ++ b("a,b\n\"line1\nline2\",x\n"), textSchema, false, 16)
  }

  "a header with no final newline" should "read no rows in both engines" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree(b("a,b"), textSchema, false, 65536)
  }

  "a trailing delimiter" should "leave an empty last field as NULL in both engines" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree(b("a,b\n1,x\n2,"), textSchema, false, 65536)
  }

  "BOM bytes inside data" should "stay as U+FEFF in both engines" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree(b("a,b\n1,x\n") ++ bom ++ b("2,y\n"), textSchema, false, 65536)
    agree(b("a,b\n") ++ bom ++ b("1,x\n"), textSchema, false, 65536)
  }

  "a trailing delimiter on a data row" should "be refused by name" in {
    // DuckDB reads both files as the single row (1, x), dropping the empty third field.
    refused(b("a,b\n1,x,"), textSchema, "record has more than 2 fields")
    refused(b("a,b\r\n1,x,\r\n"), textSchema, "record has more than 2 fields")
    refused(b("a,b,\n1,x\n"), textSchema, "header has 3 fields")
  }

  "a second BOM" should "be refused by name" in {
    // DuckDB strips both BOMs and reads (1, x).
    refused(bom ++ bom ++ b("a,b\n1,x\n"), textSchema, "header name 1 is")
  }

  "a file of only a BOM" should "be refused by name" in {
    refused(bom, textSchema, "header has 1 fields")
  }

  "an empty file" should "read no rows" in {
    scarlet(Array.emptyByteArray, textSchema, 65536) shouldBe List.empty[Vector[Cell]]
  }
