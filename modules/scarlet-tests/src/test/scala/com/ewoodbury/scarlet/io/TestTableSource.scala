package com.ewoodbury.scarlet.io

import java.nio.file.Files

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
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
      val csvLazy = DistCollection
        .fromSource(CsvReader.source(csv, schema, chunkRows = 2))
        .collect()
        .map(_.cells)
        .toVector
      csvLazy shouldBe csvEager
      val ndEager = NdjsonReader.read(ndjson, schema).collect().map(_.cells).toVector
      val ndLazy = DistCollection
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
