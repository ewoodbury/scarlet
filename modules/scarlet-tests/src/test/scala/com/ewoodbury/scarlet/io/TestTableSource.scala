package com.ewoodbury.scarlet.io

import java.nio.file.Files

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * CSV and NDJSON table sources stream one chunk at a time and match `read` on the same file.
 */
class TestTableSource extends AnyFlatSpec with Matchers:

  ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("a", ColumnKind.Int32),
    ColumnField("b", ColumnKind.Utf8),
  )

  "a table source" should "match read for CSV and NDJSON" in {
    val dir = Files.createTempDirectory("scarlet-table-source")
    val csv = dir.resolve("rows.csv")
    val ndjson = dir.resolve("rows.ndjson")
    Files.writeString(csv, "a,b\n1,one\n2,two\n3,three\n4,four\n")
    Files.writeString(
      ndjson,
      """{"a":1,"b":"one"}
                                |{"a":2,"b":"two"}
                                |{"a":3,"b":"three"}
                                |{"a":4,"b":"four"}
                                |""".stripMargin,
    )
    try
      val csvEager = CsvReader.read(csv, schema).collect().map(_.cells).toVector
      val csvLazy = Dataset
        .fromSource(CsvReader.source(csv, schema, chunkRows = 2))
        .collect()
        .map(_.cells)
        .toVector
      csvLazy shouldBe csvEager
      val ndEager = NdjsonReader.read(ndjson, schema).collect().map(_.cells).toVector
      val ndLazy = Dataset
        .fromSource(NdjsonReader.source(ndjson, schema, chunkRows = 2))
        .collect()
        .map(_.cells)
        .toVector
      ndLazy shouldBe ndEager
    finally
      val _ = Files.deleteIfExists(csv)
      val _ = Files.deleteIfExists(ndjson)
      val _ = Files.deleteIfExists(dir)
  }

  it should "skip parsing unprojected columns in CSV and NDJSON sources" in {
    val dir = Files.createTempDirectory("scarlet-table-source-projection")
    val csv = dir.resolve("rows.csv")
    val ndjson = dir.resolve("rows.ndjson")
    val wide = Vector(
      ColumnField("a", ColumnKind.Int32),
      ColumnField("b", ColumnKind.Int32),
    )
    Files.writeString(csv, s"a,b\n1,not-an-int\n2,${"x" * 10000}\n")
    Files.writeString(
      ndjson,
      """{"a":1,"b":{"nested":[1,2]}}
        |{"a":2,"b":"not-an-int"}
        |""".stripMargin,
    )
    try
      val csvCursor = CsvReader.source(csv, wide, chunkRows = 1).scan(Some(Seq("a")), None)
      val csvValues =
        try csvCursor.toVector.flatMap(batch => (0 until batch.rowCount).map(batch.ints(0)))
        finally csvCursor.close()
      csvValues shouldBe Vector(1, 2)
      val ndCursor = NdjsonReader.source(ndjson, wide, chunkRows = 1).scan(Some(Seq("a")), None)
      val ndValues =
        try ndCursor.toVector.flatMap(batch => (0 until batch.rowCount).map(batch.ints(0)))
        finally ndCursor.close()
      ndValues shouldBe Vector(1, 2)
    finally
      val _ = Files.deleteIfExists(csv)
      val _ = Files.deleteIfExists(ndjson)
      val _ = Files.deleteIfExists(dir)
  }
