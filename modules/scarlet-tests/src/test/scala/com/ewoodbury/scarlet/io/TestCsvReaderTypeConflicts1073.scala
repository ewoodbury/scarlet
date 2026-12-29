package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, File}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.sql.{DriverManager, ResultSet}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * Assignment 1073: CSV columns whose values conflict with the inferred or given type. Scarlet and
 * DuckDB agree on clean rows, empty fields (null in every kind), exponent and leading-dot float
 * forms, duplicates and very long fields. A text value in a numeric column, a value outside the
 * declared kind's range, or a text value in a Bool column fails on both engines; Scarlet names the
 * line and the column. `CsvReader.infer` keeps a column that is numeric for some sampled rows and
 * text for others as Utf8, so a later typed read of the inferred schema does not fail.
 */
final class TestCsvReaderTypeConflicts1073 extends AnyFlatSpec with Matchers:

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Float64),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("flag", ColumnKind.Bool),
  )

  private val duckColumns = "'id':'INTEGER','v':'DOUBLE','name':'VARCHAR','flag':'BOOLEAN'"

  private def scarlet(text: String): List[Vector[Cell]] =
    CsvReader
      .readWithBuffer(
        new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)),
        schema,
        1,
        ',',
        true,
        None,
        65536,
      )
      .collect()
      .map(_.cells)
      .toList

  private def cell(value: Object): Cell =
    if value == null then Cell.Null
    else
      value match
        case v: java.lang.Integer => Cell.Int32(v.intValue())
        case v: java.lang.Long => Cell.Int64(v.longValue())
        case v: java.lang.Double => Cell.Float64(v.doubleValue())
        case v: java.lang.Boolean => Cell.Bool(v.booleanValue())
        case v: String => Cell.Utf8(v)

  private def duck(text: String): List[Vector[Cell]] =
    val file = File.createTempFile("csv1073", ".csv")
    try
      Files.write(file.toPath, text.getBytes(StandardCharsets.UTF_8))
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        val rs: ResultSet = statement.executeQuery(
          s"select * from read_csv('${file.getAbsolutePath}', header = true, columns = {$duckColumns}, sample_size = -1) order by 1",
        )
        def loop(): List[Vector[Cell]] =
          if rs.next() then
            Vector.tabulate(rs.getMetaData.getColumnCount)(i =>
              cell(rs.getObject(i + 1)),
            ) :: loop()
          else List.empty
        loop()
      finally connection.close()
    finally file.delete()

  private def agree(text: String): Unit =
    Class.forName("org.duckdb.DuckDBDriver")
    scarlet(text) shouldBe duck(text)

  private def refused(text: String, message: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy scarlet(text)
    thrown.getMessage should include(message)

  "typed reads" should "agree with DuckDB on clean and null-bearing rows" in {
    agree("id,v,name,flag\n1,1.5,ada,true\n2,2.5,bob,false\n")
    agree("id,v,name,flag\n1,,ada,true\n2,,bob,false\n")
    agree("id,v,name,flag\n,1.5,ada,true\n,2.5,bob,false\n")
    agree("id,v,name,flag\n1,1.5,,true\n2,2.5,,false\n")
    agree("id,v,name,flag\n1,1.5,ada,true\n2,2.5,bob,false\n3,3.5,ada,true\n")
    agree("id,v,name,flag\n1,1e3,ada,true\n2,.5,bob,false\n")
    agree("id,v,name,flag\n1,1.5,ada,true\n2,999999999999999999999999,bob,false\n")
    agree("id,v,name,flag\n1,1.5," + ("x" * 500) + ",true\n")
    agree("id,v,name,flag\n1,1.5,\"ada, x\",true\n")
  }

  it should "refuse text in a numeric column, naming the line and column" in {
    refused(
      "id,v,name,flag\n1,1.5,ada,true\n2,2.5,bob,false\n3,xyz,cyd,true\n",
      "line 4, column v",
    )
    refused("id,v,name,flag\n1,1.5,ada,true\nfoo,2.5,bob,false\n", "line 3, column id")
    refused("id,v,name,flag\n1,1.2.3,ada,true\n", "line 2, column v")
  }

  it should "refuse a value outside the declared range or kind" in {
    refused("id,v,name,flag\n99999999999,1.5,ada,true\n", "line 2, column id")
    refused("id,v,name,flag\n1,1.5,ada,yes\n", "line 2, column flag")
    refused("id,v,name,flag\n1,1.5,ada,1\n", "line 2, column flag")
  }

  "inference" should "keep a numeric-then-text column as Utf8" in {
    CsvReader.infer(
      new ByteArrayInputStream(
        "id,v,name\n1,1.5,ada\n2,2.5,bob\n3,xyz,cyd\n".getBytes(StandardCharsets.UTF_8),
      ),
      ',',
      1000,
    ) shouldBe Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("v", ColumnKind.Utf8),
      ColumnField("name", ColumnKind.Utf8),
    )
    CsvReader.infer(
      new ByteArrayInputStream("id,v\n1,1.5\n2,2.5\n".getBytes(StandardCharsets.UTF_8)),
      ',',
      1000,
    ) shouldBe Vector(ColumnField("id", ColumnKind.Int32), ColumnField("v", ColumnKind.Float64))
  }
