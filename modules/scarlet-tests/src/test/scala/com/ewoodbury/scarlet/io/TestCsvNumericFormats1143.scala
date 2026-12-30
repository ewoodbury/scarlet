package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, File}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * Assignment 1143: numeric text formats for `Int32`, `Int64` and `Float64` columns, compared with
 * DuckDB's `read_csv` using matching types. Integers take plain digits only: leading zeros and
 * `-0` agree, while exponent form, a leading `+`, a trailing `.`, surrounding spaces, hex and
 * underscore separators are refused by name. Doubles take exponent form, a leading `+`, leading
 * zeros, a trailing or leading `.` and integer form, but refuse `inf`, `nan` and surrounding
 * spaces. A thousands separator is refused in both engines. A blank line is skipped in Scarlet,
 * where DuckDB reads a NULL row. Temporal and UUID conversions are covered by 996.
 */
final class TestCsvNumericFormats1143 extends AnyFlatSpec with Matchers:

  private val intSchema = Vector(ColumnField("n", ColumnKind.Int32))
  private val longSchema = Vector(ColumnField("n", ColumnKind.Int64))
  private val doubleSchema = Vector(ColumnField("x", ColumnKind.Float64))

  private def scarlet(bytes: Array[Byte], sch: Vector[ColumnField]): List[Vector[Cell]] =
    val in = new ByteArrayInputStream(bytes)
    CsvReader.readWithBuffer(in, sch, 1, ',', true, None, 65536).collect().toList.map(_.cells)

  private def duck(
      bytes: Array[Byte],
      sch: Vector[ColumnField],
      colType: String,
  ): List[Vector[Cell]] =
    val colName = sch.headOption.map(_.name).getOrElse("c")
    val file = File.createTempFile("csv1143", ".csv")
    try
      Files.write(file.toPath, bytes)
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        val rs = statement.executeQuery(
          s"select * from read_csv('${file.getAbsolutePath}', header = true, columns = {'$colName': '$colType'}, sample_size = -1) order by 1",
        )
        def loop(): List[Vector[Cell]] =
          if rs.next() then
            val raw = rs.getObject(1)
            val cell =
              if raw == null then Cell.Null
              else
                colType match
                  case "INTEGER" => Cell.Int32(rs.getInt(1))
                  case "BIGINT" => Cell.Int64(rs.getLong(1))
                  case _ => Cell.Float64(rs.getDouble(1))
            Vector(cell) :: loop()
          else List.empty
        loop().reverse
      finally connection.close()
    finally file.delete()

  private def b(text: String): Array[Byte] = text.getBytes(StandardCharsets.UTF_8)

  private def agree(csv: String, sch: Vector[ColumnField], colType: String): Unit =
    // DuckDB reads the file ordered by value; Scarlet preserves file order.
    val bytes = b(csv)
    scarlet(bytes, sch).sortBy(_.toString) shouldBe duck(bytes, sch, colType).sortBy(_.toString)

  private def refused(csv: String, sch: Vector[ColumnField], message: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy scarlet(b(csv), sch)
    thrown.getMessage should include(message)

  "integers" should "take plain digits, leading zeros and negative zero" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree("n\n007\n", intSchema, "INTEGER")
    agree("n\n-0\n", intSchema, "INTEGER")
    agree("n\n42\n-5\n0\n2147483647\n", intSchema, "INTEGER")
    agree("n\n0007\n", longSchema, "BIGINT")
    agree("n\n9223372036854775807\n-9223372036854775808\n", longSchema, "BIGINT")
  }

  "integers" should "refuse exponent, sign, dot, spaces, hex and underscore forms" in {
    // DuckDB converts each of these to an integer value.
    refused("n\n1e3\n", intSchema, "'1e3': not a decimal digit")
    refused("n\n+5\n", intSchema, "'+5': not a decimal digit")
    refused("n\n5.\n", intSchema, "'5.': not a decimal digit")
    refused("n\n 42 \n", intSchema, "' 42 ': not a decimal digit")
    refused("n\n0x10\n", intSchema, "'0x10': not a decimal digit")
    refused("n\n1_000\n", intSchema, "'1_000': not a decimal digit")
    refused("n\n2147483648\n", intSchema, "outside the Int32 range")
    refused("n\n1e3\n", longSchema, "'1e3': not a decimal digit")
  }

  "doubles" should "take exponent, sign, zero padding and dot forms" in {
    Class.forName("org.duckdb.DuckDBDriver")
    agree("x\n1.5e3\n", doubleSchema, "DOUBLE")
    agree("x\n+1.5\n", doubleSchema, "DOUBLE")
    agree("x\n007.5\n", doubleSchema, "DOUBLE")
    agree("x\n5.\n", doubleSchema, "DOUBLE")
    agree("x\n.5\n", doubleSchema, "DOUBLE")
    agree("x\n1E3\n", doubleSchema, "DOUBLE")
    agree("x\n1.5e-3\n", doubleSchema, "DOUBLE")
    agree("x\n5\n", doubleSchema, "DOUBLE")
    agree("x\n-1.5\n0.0\n100.25\n", doubleSchema, "DOUBLE")
  }

  "doubles" should "refuse inf, nan and surrounding spaces" in {
    // DuckDB reads inf and nan as infinities and NaN, and trims spaces.
    refused("x\ninf\n", doubleSchema, "'inf': not a number")
    refused("x\n-inf\n", doubleSchema, "'-inf': not a number")
    refused("x\nnan\n", doubleSchema, "'nan': not a number")
    refused("x\nNaN\n", doubleSchema, "'NaN': not a number")
    refused("x\nInfinity\n", doubleSchema, "'Infinity': not a number")
    refused("x\n 1.5 \n", doubleSchema, "' 1.5 ': not a number")
  }

  "thousands separators" should "be refused in both engines" in {
    // DuckDB raises a conversion error on these quoted fields as well.
    refused("n\n\"1,000\"\n", intSchema, "'1,000': not a decimal digit")
    refused("x\n\"1,000.5\"\n", doubleSchema, "'1,000.5': not a number")
  }

  "a blank line" should "be skipped" in {
    // DuckDB reads a blank line as a NULL row; Scarlet skips blank records.
    scarlet(b("n\n\n"), intSchema) shouldBe List.empty[Vector[Cell]]
    scarlet(b("x\n\n"), doubleSchema) shouldBe List.empty[Vector[Cell]]
  }
