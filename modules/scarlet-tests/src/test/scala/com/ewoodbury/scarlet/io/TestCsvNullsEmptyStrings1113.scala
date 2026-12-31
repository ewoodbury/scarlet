package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, File}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*

/**
 * Assignment 1113: CSV nulls and empty strings — empty unquoted fields, quoted empty strings
 * (`""`), the literal text `NULL`, whitespace-only fields and missing trailing fields across
 * `Utf8`, `Int32`, `Float64` and `Date` columns, read by Scarlet and by DuckDB's `read_csv` with
 * matching options. Sorted row comparison, since DuckDB's parallel CSV scan does not preserve file
 * order. Shapes Scarlet refuses are pinned by name.
 */
final class TestCsvNullsEmptyStrings1113 extends AnyFlatSpec with Matchers:

  private val schema = Vector(
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("i", ColumnKind.Int32),
    ColumnField("d", ColumnKind.Float64),
    ColumnField("dt", ColumnKind.Date),
  )

  private def bytes(text: String): Array[Byte] = text.getBytes(StandardCharsets.UTF_8)

  private def scarlet(csv: String): List[Vector[Cell]] =
    CsvReader
      .readWithBuffer(new ByteArrayInputStream(bytes(csv)), schema, 1, ',', true, None, 65536)
      .collect()
      .map(_.cells)
      .toList

  private def duck(csv: String): List[Vector[Cell]] =
    val file = File.createTempFile("csv1113", ".csv")
    try
      Files.write(file.toPath, bytes(csv))
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        val rs = statement.executeQuery(
          s"select * from read_csv('${file.getAbsolutePath}', header = true, sample_size = -1, " +
            "columns = {'s': 'VARCHAR', 'i': 'INTEGER', 'd': 'DOUBLE', 'dt': 'DATE'}) order by 1, 2",
        )
        def loop(): List[Vector[Cell]] =
          if rs.next() then
            def text: Cell =
              if rs.getObject(1) == null then Cell.Null else Cell.Utf8(rs.getString(1))
            def int: Cell =
              if rs.getObject(2) == null then Cell.Null else Cell.Int32(rs.getInt(2))
            def dbl: Cell =
              if rs.getObject(3) == null then Cell.Null else Cell.Float64(rs.getDouble(3))
            def date: Cell =
              if rs.getObject(4) == null then Cell.Null
              else
                rs.getObject(4) match
                  case d: java.time.LocalDate => Cell.Date(d.toEpochDay.toInt)
                  case other =>
                    throw new IllegalStateException(s"unexpected date ${other.getClass}")
            Vector(text, int, dbl, date) :: loop()
          else List.empty
        loop().reverse
      finally connection.close()
    finally file.delete()

  private def agree(csv: String): Unit =
    scarlet(csv).sortBy(_.toString) shouldBe duck(csv).sortBy(_.toString)

  "empty unquoted fields" should "match DuckDB" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree("s,i,d,dt\nalice,1,1.5,2024-01-01\n,2,2.5,2024-01-02\ncarol,,7.5,2024-01-07\n")
    agree("s,i,d,dt\ndave,8,,2024-01-08\neve,9,9.5,\nfrank,10,10.5,2024-01-10\n")
  }

  "quoted empty strings" should "match DuckDB" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree("s,i,d,dt\n\"\",3,3.5,2024-01-03\n\"\",4,4.5,2024-01-04\n")
  }

  private def refused(csv: String, message: String): Unit =
    val thrown = intercept[IllegalArgumentException](scarlet(csv))
    thrown.getMessage should include(message)

  "the literal text NULL" should "be refused in numeric columns, where DuckDB reads NULL" in {
    // DuckDB's default nullstr includes 'NULL', so `NULL` in an int/double column reads as NULL.
    // Scarlet converts only the empty field, so the text is parsed as a number and rejected.
    refused("s,i,d,dt\nbob,NULL,6.5,2024-01-06\n", "not a decimal digit")
    refused("s,i,d,dt\ncarol,7,NULL,2024-01-07\n", "not a number")
  }

  "the literal text NULL" should "stay text in a string column" in {
    Class.forName("org.duckdb.DuckDBDriver")
    // DuckDB also reads NULL in a VARCHAR column as NULL; Scarlet keeps it as text.
    scarlet("s,i,d,dt\nNULL,4,4.5,2024-01-04\n") shouldBe
      List(Vector(Cell.Utf8("NULL"), Cell.Int32(4), Cell.Float64(4.5), Cell.Date(19726)))
  }

  "whitespace-only fields" should "be refused in numeric columns, where DuckDB trims" in {
    Class.forName("org.duckdb.DuckDBDriver")
    refused("s,i,d,dt\nx, 6,6.5,2024-01-06\n", "not a decimal digit")
    refused("s,i,d,dt\nx,6, 6.5,2024-01-06\n", "not a number")
  }

  "whitespace-only string fields" should "match DuckDB" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree("s,i,d,dt\n ,5,5.5,2024-01-05\n")
  }

  "missing trailing fields" should "be refused, where DuckDB fills NULL" in {
    Class.forName("org.duckdb.DuckDBDriver")
    refused("s,i,d,dt\nbob,6\n", "record has 2 fields, the schema has 4")
    refused("s,i,d,dt\ndave\n", "record has 1")
  }

  "a mixed nulls file" should "match DuckDB row for row" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree(
      "s,i,d,dt\nalice,1,1.5,2024-01-01\n,2,2.5,2024-01-02\n\"\",3,3.5,2024-01-03\n ,5,5.5,2024-01-05\ncarol,,7.5,2024-01-07\ndave,8,,2024-01-08\neve,9,9.5,\nfrank,10,10.5,2024-01-10\n",
    )
  }
