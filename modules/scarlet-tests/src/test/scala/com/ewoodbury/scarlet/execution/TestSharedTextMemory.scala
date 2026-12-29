package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, QueryOptions, Row}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Long texts of a small table are charged once, however many joined rows name them. */
class TestSharedTextMemory extends AnyFlatSpec with Matchers:

  private val MB = 1L << 20
  private val rows = 400000
  private val names = 2000

  private def written(name: String, columns: Vector[Column])(body: Path => Unit): Unit =
    val path = Files.createTempFile(name, ".parquet")
    try
      ParquetWriter.write(Dataset.fromColumns(columns), path, rowGroupRows = 50000)
      body(path)
    finally
      val _ = Files.deleteIfExists(path)

  private def table(path: Path, fields: ColumnField*): Dataset[Row] =
    Dataset.fromSource(ParquetReader.source(path, fields.toVector))

  "a join" should "not charge the texts of its right side again for each batch" in {
    ExecutionModuleSupport.initialize()
    // 4 MB of names. Charged for each batch of 4096 rows they would be 400 MB.
    val texts = Array.tabulate(names)(i => s"$i-" + "x" * 2000)
    written("scarlet-big", Vector(Column.int64("k", Array.tabulate(rows)(i => (i % names).toLong)))) {
      big =>
        written(
          "scarlet-small",
          Vector(Column.int64("id", Array.tabulate(names)(_.toLong)), Column.utf8("name", texts)),
        ) { small =>
          val tables = Map(
            "big" -> table(big, ColumnField("k", ColumnKind.Int64)),
            "small" -> table(
              small,
              ColumnField("id", ColumnKind.Int64),
              ColumnField("name", ColumnKind.Utf8),
            ),
          )
          StreamedJoin.resetRunsForTest()
          Sql.run("SELECT k, name FROM big JOIN small ON k = id", tables) match
            case QueryResult.Rows(found) =>
              found.collect(QueryOptions(memoryLimitBytes = Some(100 * MB))).size shouldBe rows
            case other => fail(s"not rows: $other")
          StreamedJoin.runsForTest should be > 0
        }
    }
  }
