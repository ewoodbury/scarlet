package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.matchers.should.Matchers
import org.scalatest.{BeforeAndAfterAll, Suite}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, SpillStore}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Plan, WideInput}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Runs SQL with spilling off and through files, over a table `t` and a table `u` that share their
 * column names. No run may leave a file or a reservation.
 */
trait SpillCheck extends Matchers with BeforeAndAfterAll:
  this: Suite =>

  private val original = EngineConfig.get
  protected lazy val spills: Path = Files.createTempDirectory("scarlet-spill-check")
  private lazy val base = original.copy(
    threadPoolSize = 8,
    spillEnabled = false,
    columnarExecution = true,
    spillDirectory = spills.toString,
  )

  override def beforeAll(): Unit =
    super.beforeAll()
    ExecutionModuleSupport.initialize()

  override def afterAll(): Unit =
    EngineConfig.set(original)
    Files.deleteIfExists(spills)
    super.afterAll()

  protected val Tiny: Long = 64L << 10
  protected val Usual: Long = 16L << 20

  /** Keys that repeat, one that nine rows of ten have, nulls, and a row number of its own. */
  protected def rowsOf(rows: Int, seed: Int): Dataset[Row] =
    def ints(at: Int => Int) = Array.tabulate(rows)(at)
    def present(every: Int) = Array.tabulate(rows)(i => (i + seed) % every != 0)
    SqlFixtures.columns(
      WideInput.ints("id", ints(i => i + seed)),
      WideInput.nullableInts("k", ints(i => (i * 7919L % 997L).toInt), present(13)),
      WideInput.ints("hot", ints(i => if i % 10 != 0 then 7 else i % 5000)),
      WideInput.nullableLongs(
        "v",
        Array.tabulate(rows)(i => (i + seed) * 31L % 45001L - 2000L),
        present(17),
      ),
      WideInput.nullableStrings(
        "w",
        Array.tabulate(rows)(i => s"wört ${(i + seed) % 3001}"),
        present(19),
      ),
      WideInput.decimals("d", 15, 2, Array.tabulate(rows)(i => (i * 700L + seed) % 50000L)),
      WideInput.dates("day", ints(i => (i + seed) % 900)),
      WideInput.doubles("x", Array.tabulate(rows)(i => ((i + seed) % 2003) * 0.25)),
      WideInput.bools("b", Array.tabulate(rows)(i => (i / 3) % 2 == 0)),
    )

  protected def tables(rows: Int): Map[String, Dataset[Row]] =
    Map("t" -> rowsOf(rows, 0), "u" -> rowsOf(rows / 2, 100))

  protected def dataset(sql: String, input: Map[String, Dataset[Row]]): Dataset[Row] =
    Sql.run(sql, input) match
      case QueryResult.Rows(found) => found
      case QueryResult.Value(_, _) => fail(s"one value: $sql")

  protected def inMemory(sql: String, input: Map[String, Dataset[Row]]): Vector[Vector[Cell]] =
    EngineConfig.set(base)
    dataset(sql, input).collect().toVector.map(_.cells)

  /** The rows of `sql` with spilling on, and how many files it wrote. */
  protected def spilled(
      sql: String,
      input: Map[String, Dataset[Row]],
      budget: Long,
      threads: Int = 8,
      optimize: Boolean = true,
  ): (Vector[Vector[Cell]], Long) =
    EngineConfig.set(spilling(budget).copy(threadPoolSize = threads, optimize = optimize))
    val measured = dataset(sql, input).collectMeasured()
    SpillStore.listForTest(spills) shouldBe empty
    MemoryPool.shared.usedBytes shouldBe 0L
    (measured.result.toVector.map(_.cells), measured.metrics.spillFileCount)

  protected def spilling(budget: Long): EngineConfig =
    base.copy(spillEnabled = true, spillBudgetBytes = budget)

  /** Checks that both hold the same rows equally often, and shows a few that differ. */
  protected def sameBag(got: Vector[Vector[Cell]], wanted: Vector[Vector[Cell]]): Unit =
    got.size shouldBe wanted.size
    got.diff(wanted).take(3) shouldBe empty

  /** Runs `sql` in a query of its own, and `check` before that query gives up its memory. */
  protected def inQuery[A](
      sql: String,
      input: Map[String, Dataset[Row]],
      options: QueryOptions = QueryOptions.default,
      conf: EngineConfig = spilling(Tiny),
  )(check: (QueryContext, () => Seq[ColumnBatch]) => A): A =
    EngineConfig.set(conf)
    val plan = dataset(sql, input).plan
    val query = QueryContext.of(conf, ScarletRuntime.get, options)
    QueryContext.run(query) { running =>
      TableScanRun.withBound(plan) {
        case Plan.RelOp(rel, sources) =>
          val op = PhysicalPlanner.physical(rel, sources)._1.getOrElse(fail(s"not columnar: $sql"))
          check(running, () => Executor.batches(op, running))
        case other => fail(s"not columnar: $other")
      }
    }

  /** Stops `sql` once it has written some files, at many places, and once at the cap on bytes. */
  protected def leavesNothing(sql: String, input: Map[String, Dataset[Row]]): Unit =
    Vector(1, 2, 5, 13, 34).foreach { files =>
      val token = CancellationToken()
      withClue(s"$sql cancelled after $files files: ") {
        val _ = intercept[ScarletCancellationException] {
          inQuery(sql, input, QueryOptions(cancellation = Some(token))) { (query, run) =>
            val watch = new Thread(() =>
              while SpillStore.listForTest(spills).size < files && !Thread.interrupted() do
                Thread.onSpinWait()
              token.cancel(),
            )
            watch.start()
            try
              val _ = run()
            finally
              watch.interrupt()
              watch.join()
              query.memory.usedBytes shouldBe 0L
          }
        }
        SpillStore.listForTest(spills) shouldBe empty
      }
    }
    withClue(s"$sql out of disk: ") {
      inQuery(sql, input, conf = spilling(Tiny).copy(spillMaxBytes = 50000L)) { (query, run) =>
        val error = intercept[Exception](run())
        Iterator
          .iterate[Throwable](error)(_.getCause)
          .takeWhile(_ != null)
          .map(_.getMessage)
          .mkString should include("maxBytes")
        query.memory.usedBytes shouldBe 0L
        SpillStore.listForTest(spills) shouldBe empty
      }
    }
    MemoryPool.shared.usedBytes shouldBe 0L
