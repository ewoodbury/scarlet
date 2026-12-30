package com.ewoodbury.scarlet.sql

import java.nio.file.{Files, Path}
import java.util.concurrent.{Callable, CyclicBarrier, Executors, TimeUnit}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.execution.SqlBatch
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}

/**
 * A prepared statement keeps its last few plans over lazy tables. A kept plan gives what a new one
 * would, and holds no result of an earlier run.
 */
class TestPreparedPlans extends AnyFlatSpec with Matchers with SqlBatch:

  private val schema =
    Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int64))

  private def write(path: Path, rows: Int, step: Long): Unit =
    val columns = Vector(
      Column.int32("k", Array.tabulate(rows)(_ % 5)),
      Column.int64("v", Array.tabulate(rows)(_ * step)),
    )
    ParquetWriter.write(Dataset.fromColumns(columns), path)

  private def withFiles(body: (Path, Path) => Unit): Unit =
    val one = Files.createTempFile("scarlet-prepared", ".parquet")
    val two = Files.createTempFile("scarlet-prepared", ".parquet")
    try
      write(one, 100, 1L)
      write(two, 60, 3L)
      body(one, two)
    finally
      val _ = Files.deleteIfExists(one)
      val _ = Files.deleteIfExists(two)

  private def tableOf(path: Path): Dataset[Row] =
    Dataset.fromSource(ParquetReader.source(path, schema))

  private def answer(result: QueryResult): List[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
    case QueryResult.Value(value, _) =>
      List(Vector(value.fold(Cell.Null: Cell)(found => Cell.Int64(found))))

  private val grouped = "select k, count(*) as c, sum(v) as s from t group by k order by k"

  "a prepared statement over files" should "keep one plan for every table of one schema" in {
    withFiles { (one, two) =>
      val prepared = Sql.prepare(grouped)
      Vector(one, two, one).foreach { path =>
        answer(prepared.run(Map("t" -> tableOf(path)))) shouldBe
          answer(Sql.run(grouped, Map("t" -> tableOf(path))))
        prepared.keptPlans shouldBe 1
      }
      // An in-memory table is held by its own identity, and gets a plan of its own.
      val memory = DatasetPlans.ofColumns(
        Vector(WideInput.ints("k", Array(1, 1, 2)), WideInput.longs("v", Array(5L, 6L, 7L))),
        1,
      )
      answer(prepared.run(Map("t" -> memory))) shouldBe
        answer(Sql.run(grouped, Map("t" -> memory)))
      answer(prepared.run(Map("t" -> tableOf(two)))) shouldBe
        answer(Sql.run(grouped, Map("t" -> tableOf(two))))
    }
  }

  it should "keep nothing that it read from a table" in {
    withFiles { (one, _) =>
      Vector(
        "select count(*) from t",
        "select sum(v) from t where k = 1",
        "select v from t where v = (select max(v) from t)",
        "with big as (select k, v from t where v > 5) " +
          "select x.v from big x join big y on x.v = y.v order by x.v",
      ).foreach { statement =>
        withClue(s"$statement: ") {
          val prepared = Sql.prepare(statement)
          answer(prepared.run(Map("t" -> tableOf(one)))) shouldBe
            answer(Sql.run(statement, Map("t" -> tableOf(one))))
          prepared.keptPlans shouldBe 0
        }
      }
    }
  }

  it should "keep a few plans only, each for its own parameters" in {
    withFiles { (one, _) =>
      val held = Map("t" -> tableOf(one))
      val prepared = Sql.prepare("select v from t where v = ? order by v")
      (0 until 60).foreach { round =>
        val wanted = (round % 20).toLong
        answer(prepared.run(held, Seq(SqlParam.Int(wanted)), QueryOptions.default)) shouldBe
          List(Vector(Cell.Int64(wanted)))
        prepared.keptPlans should be <= 8
      }
      val long = Sql.prepare("select ? as c from t where v = 1")
      val text = "y" * 5000
      answer(long.run(held, Seq(SqlParam.Text(text)), QueryOptions.default)) shouldBe
        List(Vector(Cell.Utf8(text)))
      long.keptPlans shouldBe 0
    }
  }

  it should "tell a negative zero parameter from zero" in {
    withFiles { (one, _) =>
      val held = Map("t" -> tableOf(one))
      val statement = "select cast(? as double) as z from t where v = 1"
      val prepared = Sql.prepare(statement)
      Vector(0.0, -0.0, 0.0).foreach { value =>
        val params = Seq(SqlParam.Fractional(value))
        answer(prepared.run(held, params, QueryOptions.default)).toString shouldBe
          answer(Sql.run(statement, held, params, QueryOptions.default)).toString
      }
    }
  }

  it should "not mix one table under two names with two tables" in {
    withFiles { (one, two) =>
      val statement = "select a.v, b.v as w from a join b on a.v = b.v order by a.v"
      val prepared = Sql.prepare(statement)
      val (first, second) = (tableOf(one), tableOf(two))
      Vector((first, first), (first, second), (second, first), (first, first)).foreach { (a, b) =>
        answer(prepared.run(Map("a" -> a, "b" -> b))) shouldBe
          answer(Sql.run(statement, Map("a" -> a, "b" -> b)))
      }
    }
  }

  it should "leave the options of one run out of the next" in {
    withFiles { (one, _) =>
      val held = Map("t" -> tableOf(one))
      val prepared = Sql.prepare("select v from t order by v")
      def run(options: QueryOptions): Int =
        answer(prepared.run(held, Seq.empty, options)).size
      run(QueryOptions.default) shouldBe 100
      val plain = prepared.run(held)
      an[RowLimitExceededException] should be thrownBy run(QueryOptions(maxResultRows = Some(9L)))
      answer(plain).size shouldBe 100
      val token = new CancellationToken
      val cancelled = prepared.run(held, Seq.empty, QueryOptions(cancellation = Some(token)))
      token.cancel()
      a[ScarletCancellationException] should be thrownBy answer(cancelled)
      run(QueryOptions.default) shouldBe 100
      prepared.keptPlans shouldBe 1
    }
  }

  it should "plan again when the settings of the engine change" in {
    withFiles { (one, _) =>
      val held = Map("t" -> tableOf(one))
      val prepared = Sql.prepare(grouped)
      val before = answer(prepared.run(held))
      EngineConfig.set(base.copy(optimize = false))
      answer(prepared.run(held)) shouldBe before
      prepared.keptPlans shouldBe 2
    }
  }

  it should "serve 16 threads with their own tables and parameters" in {
    EngineConfig.set(original)
    withFiles { (one, two) =>
      val statement =
        "select k, count(*) as c, sum(v) as s from t where v >= ? group by k order by k"
      val prepared = Sql.prepare(statement)
      val wanted = Vector(one, two).map { path =>
        (0 until 12).toVector.map { from =>
          answer(
            Sql.run(
              statement,
              Map("t" -> tableOf(path)),
              Seq(SqlParam.Int(from * 9L)),
              QueryOptions.default,
            ),
          )
        }
      }
      val pool = Executors.newFixedThreadPool(16)
      try
        val start = new CyclicBarrier(16)
        val held = Vector(one, two).map(tableOf)
        val done = (0 until 16).map { worker =>
          pool.submit(
            new Callable[Vector[Boolean]]:
              def call(): Vector[Boolean] =
                start.await(60L, TimeUnit.SECONDS)
                (0 until 60).toVector.map { round =>
                  val file = (worker + round) % 2
                  val from = (worker * 7 + round) % 12
                  val found = for
                    table <- held.lift(file)
                    rows <- wanted.lift(file).flatMap(_.lift(from))
                  yield answer(
                    prepared.run(
                      Map("t" -> table),
                      Seq(SqlParam.Int(from * 9L)),
                      QueryOptions.default,
                    ),
                  ).equals(rows)
                  found.contains(true)
                },
          )
        }
        done.foreach(_.get(120L, TimeUnit.SECONDS).forall(identity) shouldBe true)
        prepared.keptPlans should be <= 8
      finally
        val _ = pool.shutdownNow()
    }
  }
