package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.parquet.internal.ChunkGather
import com.ewoodbury.scarlet.parquet.{ParquetCompression, ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Groups over a Parquet scan that writes its next rows into the arrays of the last batch. The
 * arrays are overwritten in between, so a table that kept one of them would answer wrongly.
 */
class TestFoldInCache extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val rows = 60000
  private val original = EngineConfig.get
  private val base = original.copy(threadPoolSize = 4)

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ChunkGather.scribble = true

  override def afterEach(): Unit =
    ChunkGather.scribble = false
    EngineConfig.set(original)
    super.afterEach()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("few", ColumnKind.Utf8),
    ColumnField("maybe", ColumnKind.Utf8),
    ColumnField("text", ColumnKind.Utf8),
    ColumnField("size", ColumnKind.Int64),
    ColumnField("gap", ColumnKind.Int32),
    ColumnField("cost", ColumnKind.Decimal(15, 2)),
    ColumnField("day", ColumnKind.Date),
  )

  private def columns: Vector[WideInput] =
    Vector(
      WideInput.ints("id", Array.tabulate(rows)(i => i)),
      WideInput.strings("few", Array.tabulate(rows)(i => s"k${i * 7 % 5}")),
      WideInput.nullableStrings(
        "maybe",
        Array.tabulate(rows)(i => s"m${i % 3}"),
        Array.tabulate(rows)(_ % 13 != 0),
      ),
      WideInput.strings("text", Array.tabulate(rows)(i => s"row number ${i * 7919L % rows}")),
      WideInput.longs("size", Array.tabulate(rows)(i => i * 31L % 1009)),
      WideInput.nullableInts(
        "gap",
        Array.tabulate(rows)(i => if i % 11 == 0 then 0 else i % 97),
        Array.tabulate(rows)(_ % 11 != 0),
      ),
      WideInput.decimals("cost", 15, 2, Array.tabulate(rows)(i => i * 37L % 100000)),
      WideInput.dates("day", Array.tabulate(rows)(i => 9000 + i % 400)),
    )

  private val statements = Vector(
    "select count(*) as n, sum(size) as s, min(text) as a, max(text) as b from t",
    "select sum(cost * (1 - cost)) as s, avg(size) as a, count(gap) as n from t where id > 100",
    "select sum(size) as s, min(day) as a, max(cost) as b from t where text like '%99%'",
    "select few, count(*) as n, sum(cost) as s, sum(cost * size) as p, avg(gap) as g from t group by few order by few",
    "select few, maybe, min(text) as a, max(text) as b, sum(gap) as g from t where id <> 77 group by few, maybe order by few, maybe",
    "select maybe, max(day) as d, count(gap) as n from t where size < 40 group by maybe order by maybe",
    "select gap, count(*) as n, sum(size) as s from t where cost > 3 group by gap order by gap",
    "select day, count(*) as n, min(text) as a from t group by day order by day",
    "select size, sum(cost) as s from t group by size order by size",
    "select few, count(distinct size) as n from t group by few order by few",
    "select count(*) as n, sum(id) as s from t where id % 5000 = 3",
  )

  private def run(sql: String, source: Path, columnar: Boolean): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(source, schema)))
    Sql.run(sql, tables) match
      case QueryResult.Rows(found) => found.collect().toList.map(_.cells)
      case _ => fail(s"expected rows: $sql")

  "a group that folds each batch at once" should "give the rows of the row engine" in {
    val dir = Files.createTempDirectory("fold-in-cache")
    val paths = Vector(ParquetCompression.Uncompressed, ParquetCompression.Snappy).map {
      compression =>
        val path = dir.resolve(s"$compression.parquet")
        ParquetWriter.write(
          DatasetPlans.ofColumns(columns, 1),
          path,
          rowGroupRows = 26000,
          compression = compression,
        )
        path
    }
    FusedScanGroup.resetFusedRunsForTest()
    statements.foreach { sql =>
      val expected = paths.headOption.map(run(sql, _, columnar = false)).getOrElse(Nil)
      expected.nonEmpty shouldBe true
      paths.foreach { path =>
        withClue(s"$sql: ")(run(sql, path, columnar = true) shouldBe expected)
      }
    }
    FusedScanGroup.fusedRunsForTest should be > statements.size
    (paths :+ dir).foreach(Files.delete)
  }
