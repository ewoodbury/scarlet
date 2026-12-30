package com.ewoodbury.scarlet.execution

import java.io.IOException
import java.util.concurrent.*
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.MorselScheduler
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Partition, RetryPolicy, WideInput}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.api.RunnableTask
import com.ewoodbury.scarlet.runtime.local.LocalTaskScheduler
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * A stage of few rows runs on the thread that asked for the query. The rows, the errors, and the
 * end of a cancelled, late, or interrupted query are those of a stage on the pool.
 */
@SuppressWarnings(Array("org.wartremover.warts.ThreadSleep"))
class TestSmallQueries extends AnyFlatSpec with Matchers with SqlBatch:

  private val few = ExecutorBounded.FewRows

  private def tableOf(rows: Int, partitions: Int): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array.tabulate(rows)(_ % 7), Array.tabulate(rows)(_ % 5 != 3)),
        WideInput.longs("v", Array.tabulate(rows)(_.toLong)),
      ),
      partitions,
    )

  private def answer(statement: String, tables: Map[String, Dataset[Row]]): List[Vector[Cell]] =
    Sql.run(statement, tables) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case QueryResult.Value(value, _) =>
        List(Vector(value.fold(Cell.Null: Cell)(found => Cell.Int64(found))))

  private val statements = Vector(
    "select v + 1 as w, k from t where v >= 3 order by w",
    "select k, count(*) as c, sum(v) as s from t group by k order by k",
    "select a.k, a.v, b.v as w from t a join t b on a.v = b.v order by a.v",
    "select k, v, row_number() over (partition by k order by v) as r from t order by v",
    "select distinct k from t order by k",
    "select v from t order by v desc limit 5",
  )

  /** Runs `body` on a runtime of its own and names the threads that its pool started. */
  private def onRuntime[A](scheduler: LocalTaskScheduler)(body: => A): A =
    val morsels = new MorselScheduler(2, daemon = true, namePrefix = "scarlet-morsel-small-")
    val runtime = ScarletRuntime.get.copy(scheduler = scheduler, morsels = morsels)
    ScarletRuntime.setForCurrentThread(runtime)
    try body
    finally
      ScarletRuntime.clearThreadLocal()
      runtime.close()

  private def alive(prefix: String): Boolean =
    Thread.getAllStackTraces.keySet.asScala.exists(_.getName.startsWith(prefix))

  "tables just below and above the limit" should "give the same rows" in {
    Vector(true, false).foreach { optimize =>
      EngineConfig.set(base.copy(optimize = optimize, columnarBatchSize = 1024))
      Vector(0, 1, 25, few - 1, few, few + 1, 8193).foreach { rows =>
        val one = Map("t" -> tableOf(rows, 1))
        val four = Map("t" -> tableOf(rows, 4))
        statements.foreach { statement =>
          val wanted =
            EngineConfig.withOverride(EngineConfig.get.copy(columnarExecution = false)) {
              answer(statement, one)
            }
          withClue(s"$rows rows, optimize=$optimize, $statement: ") {
            answer(statement, one) shouldBe wanted
            answer(statement, four) shouldBe wanted
          }
        }
      }
    }
  }

  "a small query" should "start no thread of the pool, and a large one should" in {
    val statement = "select v + 1 as w from t where v >= 3"
    Vector((few, false), (few + 1, true)).foreach { (rows, pooled) =>
      val prefix = s"scarlet-task-few$rows-"
      onRuntime(new LocalTaskScheduler(2, daemon = true, namePrefix = prefix)) {
        answer(statement, Map("t" -> tableOf(rows, 4))).size shouldBe rows - 3
        withClue(s"$rows rows: ")(alive(prefix) shouldBe pooled)
      }
    }
  }

  it should "still run on an executor that the host gave" in {
    val pool = Executors.newFixedThreadPool(2)
    val taken = new AtomicInteger(0)
    val counting = new AbstractExecutorService:
      override def submit[T](task: Callable[T]): Future[T] =
        val _ = taken.incrementAndGet()
        pool.submit(task)
      def execute(command: Runnable): Unit = pool.execute(command)
      def shutdown(): Unit = pool.shutdown()
      def shutdownNow(): java.util.List[Runnable] = pool.shutdownNow()
      def isShutdown: Boolean = pool.isShutdown
      def isTerminated: Boolean = pool.isTerminated
      def awaitTermination(timeout: Long, unit: TimeUnit): Boolean =
        pool.awaitTermination(timeout, unit)
    try
      onRuntime(LocalTaskScheduler.wrap(counting)) {
        answer(
          "select v + 1 as w from t where v >= 3",
          Map("t" -> tableOf(25, 1)),
        ).size shouldBe 22
      }
      taken.get should be > 0
      pool.isShutdown shouldBe false
    finally
      val _ = pool.shutdownNow()
  }

  it should "be refused by a runtime that was closed" in {
    val scheduler = new LocalTaskScheduler(2, daemon = true, namePrefix = "scarlet-task-closed-")
    scheduler.shutdown()
    onRuntime(scheduler) {
      a[RejectedExecutionException] should be thrownBy
        answer("select v + 1 as w from t where v >= 3", Map("t" -> tableOf(25, 1)))
    }
  }

  it should "fail when its thread is interrupted" in {
    Vector(25, few * 2).foreach { rows =>
      val table = Map("t" -> tableOf(rows, 2))
      val outcome = new AtomicReference[Option[(Option[Int], Boolean)]](None)
      val caller = new Thread(() =>
        Thread.currentThread().interrupt()
        val result =
          try Some(answer("select v + 1 as w from t where v >= 3", table).size)
          catch case _: InterruptedException => None
        outcome.set(Some((result, Thread.currentThread().isInterrupted))),
      )
      caller.start()
      caller.join(30000L)
      withClue(s"$rows rows: ") {
        caller.isAlive shouldBe false
        // The pool may end a large query before its caller waits, and then it has its rows.
        outcome.get().exists { (result, flag) =>
          flag && (if rows <= few then result.isEmpty else result.forall(_ == rows - 3))
        } shouldBe true
      }
    }
  }

  it should "stop when it is cancelled" in {
    val token = new CancellationToken
    token.cancel()
    val rows = DatasetPlans(DatasetPlans.plan(tableOf(25, 1)))
    a[ScarletCancellationException] should be thrownBy
      Sql
        .run(
          "select v + 1 as w from t where v >= 3",
          Map("t" -> rows),
          Seq.empty,
          QueryOptions(cancellation = Some(token)),
        )
        .match
          case QueryResult.Rows(found) => found.collect().size
          case QueryResult.Value(_, _) => 0
  }

  /** Two columns of `rows` rows. `before` runs when a scan starts. */
  private final class Source(rows: Int, before: () => Unit) extends TableSource:
    val schema: Vector[ColumnField] =
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int64))
    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      before()
      val all = Vector(
        Column.int32("k", Array.tabulate(rows)(_ % 7)),
        Column.int64("v", Array.tabulate(rows)(_.toLong)),
      )
      val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
      val read = names.flatMap(name => schema.map(_.name).zip(all).filter(_._1 == name).map(_._2))
      ColumnarCursor.of(Vector(Column.batch(read)))

  it should "stop at its deadline" in {
    val slow = new Source(25, () => Thread.sleep(300L))
    val options = QueryOptions(timeout = Some(20.millis))
    val started = System.nanoTime()
    a[TimeoutException] should be thrownBy
      Sql
        .run(
          "select k, sum(v + 1) as s from t where v >= 3 group by k order by k",
          Map("t" -> Dataset.fromSource(slow)),
          Seq.empty,
          options,
        )
        .match
          case QueryResult.Rows(found) => found.collect().size
          case QueryResult.Value(_, _) => 0
    (System.nanoTime() - started).nanos.toSeconds should be < 20L
  }

  it should "run inside another query, on a pool of one thread" in {
    EngineConfig.set(base.copy(threadPoolSize = 1))
    onRuntime(new LocalTaskScheduler(1, daemon = true, namePrefix = "scarlet-task-inner-")) {
      val inner = Map("t" -> tableOf(few * 2, 3))
      val seen = new AtomicInteger(0)
      val source = new Source(
        25,
        () =>
          val _ = seen.addAndGet(answer("select v + 1 as w from t where v >= 3", inner).size),
      )
      answer(
        "select a.v, b.v as w from t a join t b on a.v = b.v order by a.v",
        Map("t" -> Dataset.fromSource(source)),
      ).size shouldBe 25
      seen.get should be >= few * 2 - 3
    }
  }

  "a scheduler given few rows" should "retry as it does on its pool" in {
    val scheduler = new LocalTaskScheduler(2, daemon = true, namePrefix = "scarlet-task-retry-")
    val policy = RetryPolicy.ExponentialBackoff(2, 1.millis, 2.millis)
    def failing(times: Int, attempts: AtomicInteger) = new RunnableTask[Int, String]:
      def run(): Partition[String] =
        if attempts.incrementAndGet() <= times then throw new IOException("transient")
        else Partition(Seq(Thread.currentThread.getName))
    try
      val attempts = new AtomicInteger(0)
      scheduler.submitFew(Seq(failing(2, attempts)), policy).flatMap(_.data) shouldBe
        Seq(Thread.currentThread.getName)
      attempts.get shouldBe 3
      val again = new AtomicInteger(0)
      an[IOException] should be thrownBy scheduler.submitFew(Seq(failing(9, again)), policy)
      again.get shouldBe 3
    finally scheduler.shutdown()
  }
