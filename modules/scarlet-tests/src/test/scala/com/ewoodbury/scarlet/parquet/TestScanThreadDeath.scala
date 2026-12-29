package com.ewoodbury.scarlet.parquet

import java.nio.file.Files

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.internal.ChunkedTableSource
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/** A scan thread that runs out of memory ends the scan with that error, not with a later one. */
class TestScanThreadDeath extends AnyFlatSpec with Matchers:

  "a scan" should "end with the error that ended one of its threads" in {
    ExecutionModuleSupport.initialize()
    val path = Files.createTempFile("scarlet-thread-death", ".parquet")
    try
      val data = Dataset.fromColumns(Vector(Column.int32("id", Array.tabulate(20000)(identity))))
      ParquetWriter.write(data, path, rowGroupRows = 5000)
      ParquetReader.source(path, Vector(ColumnField("id", ColumnKind.Int32))) match
        case chunked: ChunkedTableSource =>
          Vector(1, 4).foreach { workers =>
            val error = intercept[OutOfMemoryError] {
              chunked.foldChunks[Unit](
                None,
                None,
                None,
                None,
                Vector.empty,
                workers,
                () => (),
                (_, _, span) =>
                  if span.group == 2 then throw new OutOfMemoryError("planted") else true,
              )
            }
            error.getMessage shouldBe "planted"
          }
        case other => fail(s"not a chunked source: $other")
    finally
      val _ = Files.deleteIfExists(path)
  }
