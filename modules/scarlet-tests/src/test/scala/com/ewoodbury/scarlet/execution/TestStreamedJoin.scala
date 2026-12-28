package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, Int32Column, WideBatch}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.parquet.internal.ChunkGather
import com.ewoodbury.scarlet.parquet.{ParquetCompression, ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Inner joins a Parquet scan runs batch by batch. The scan writes over its arrays in between, so a
 * result that still used one of them would be wrong.
 */
class TestStreamedJoin extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  // Every third run of 4096 rows has keys that no row of `u` has.
  private def large = Vector(
    WideInput.ints("id", Array.tabulate(rows)(i => i)),
    WideInput.ints(
      "u_ref",
      Array.tabulate(rows)(i => if i / 4096 % 3 == 1 then -5 else i * 7 % 500),
    ),
    WideInput.nullableLongs(
      "v_ref",
      Array.tabulate(rows)(i => i * 13L % 90),
      Array.tabulate(rows)(_ % 17 != 0),
    ),
    WideInput.strings("word", Array.tabulate(rows)(i => s"w${i % 41}")),
    WideInput.decimals("cost", 15, 2, Array.tabulate(rows)(i => i * 37L % 100000)),
  )

  private def middle = Vector(
    WideInput.ints("u_id", Array.tabulate(400)(i => i)),
    WideInput.strings("u_name", Array.tabulate(400)(i => s"name ${i % 9}")),
    WideInput.longs("u_size", Array.tabulate(400)(i => i * 3L)),
  )

  // Two rows for each key.
  private def small = Vector(
    WideInput.longs("v_id", Array.tabulate(100)(i => i / 2L)),
    WideInput.strings("v_word", Array.tabulate(100)(i => s"w${i % 41}")),
  )

  private val statements = Vector(
    "select count(*) as n, sum(cost) as s from t join u on u_ref = u_id",
    "select u_name, count(*) as n, sum(cost * u_size) as s from t join u on u_ref = u_id group by u_name order by u_name",
    "select id, u_name, cost from t join u on u_ref = u_id where u_size > 30",
    "select id, word, u_size + id as total from t join u on u_ref = u_id where word like '%3%'",
    "select id, v_word, u_name from t join u on u_ref = u_id join v on v_ref = v_id",
    "select v_word, sum(u_size) as s, min(u_name) as a from t join u on u_ref = u_id join v on v_ref = v_id group by v_word order by v_word",
    "select id, u_name from t join u on u_ref = u_id where word = 'w3' and u_name = 'name 4' or word = 'w5' and u_name = 'name 7'",
    "select id, u_name from t join u on u_ref = u_id where u_size < 0",
    "select u_name, id from t join u on u_ref = u_id order by cost desc, id limit 20",
  )

  private def run(
      sql: String,
      paths: Map[String, (Path, Vector[ColumnField])],
      columnar: Boolean,
  ) =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    val tables = paths.map { case (name, (path, schema)) =>
      name -> Dataset.fromSource(ParquetReader.source(path, schema))
    }
    Sql.run(sql, tables) match
      case QueryResult.Rows(found) => found.collect().toList.map(_.cells)
      case _ => fail(s"expected rows: $sql")

  "a scan that joins each batch at once" should "give the rows of the row engine" in {
    val dir = Files.createTempDirectory("streamed-join")
    val paths = Map("t" -> large, "u" -> middle, "v" -> small).map { (name, columns) =>
      val path = dir.resolve(s"$name.parquet")
      ParquetWriter.write(
        DatasetPlans.ofColumns(columns, 1),
        path,
        rowGroupRows = 26000,
        compression = ParquetCompression.Snappy,
      )
      name -> (path, WideColumns(columns).fields)
    }
    val streamed = statements.count { sql =>
      val expected = run(sql, paths, columnar = false)
      StreamedJoin.resetRunsForTest()
      withClue(s"$sql: ")(run(sql, paths, columnar = true) shouldBe expected)
      StreamedJoin.runsForTest > 0
    }
    streamed should be > statements.size / 2
    paths.values.foreach((path, _) => Files.delete(path))
    Files.delete(dir)
  }

  "a batch that ends early" should "leave a kept result of the later steps alone" in {
    val fields = Vector(ColumnField("n", ColumnKind.Int32))
    val pipe = ChunkPipe
      .of(fields)
      .narrow(
        Vector(Step.Filter(0, ColumnCompare(CompareOp.Ge, ColumnLiteral.Int32(0)))),
      )
      .narrow(Vector(Step.Compute(ColumnExpr.Add(0, 0), "twice")))
      .open()
    def batch(value: Int) =
      WideBatch.encode(WideColumns(Vector(WideInput.ints("n", Array.fill(1000)(value)))))
    val kept = pipe.run(batch(1))
    val _ = pipe.keep()
    pipe.run(batch(-1)).length shouldBe 0
    pipe.reuse()
    val next = pipe.run(batch(2))
    def last(of: ColumnBatch) = of.columns.lastOption.collect { case c: Int32Column =>
      c.values(0)
    }
    last(next) shouldBe Some(4)
    last(kept) shouldBe Some(2)
  }
