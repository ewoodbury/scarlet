package com.ewoodbury.scarlet.execution

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{Callable, CancellationException, CountDownLatch, Executors, TimeUnit}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.internal.{DatasetPlans, ScarletEngineAccess}
import com.ewoodbury.scarlet.columnar.internal.SpillStore
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.core.{Row as CoreRow, *}
import com.ewoodbury.scarlet.io.{CsvReader, NdjsonReader}
import com.ewoodbury.scarlet.javaapi.{Row as JavaRow, ScarletEngine as JavaEngine, Table}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Stress on one shared `ScarletEngine`: eight threads run SQL, typed, wide, and file-read
 * workloads repeatedly and every result equals the single-threaded baseline; concurrent spilling
 * queries under a one-byte budget each report their own spill and match the non-spill baseline;
 * cancelling one in-flight query fails only that query while siblings finish and the engine stays
 * usable; concurrent measured actions keep their query ids, row counts, and spill counters apart;
 * the Java facade runs the same count/collect scenario on one shared engine; and the private spill
 * directory holds no leftover files afterwards. Thread counts and iterations are bounded, every
 * join carries a timeout, and spill is enabled only inside the spill tests, never by default.
 */
class TestConcurrentEngineStress extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  override def afterEach(): Unit =
    EngineConfig.set(originalConf)
    ()

  "eight threads running SQL, typed, wide, and file reads on one shared engine" should
    "match the single-threaded baseline on every result" in {
      withTempDir("scarlet-concurrent-stress") { dir =>
        val fileSchema = Vector(
          ColumnField("id", ColumnKind.Int32),
          ColumnField("name", ColumnKind.Utf8),
        )
        val csvPath = dir.resolve("data.csv")
        Files.write(csvPath, "id,name\n1,ada\n2,bob\n3,cleo\n".getBytes(StandardCharsets.UTF_8))
        val ndjsonPath = dir.resolve("data.ndjson")
        Files.write(
          ndjsonPath,
          """{"id":1,"name":"ada"}
          |{"id":2,"name":"bob"}
          |{"id":3,"name":"cleo"}
          |""".stripMargin.getBytes(StandardCharsets.UTF_8),
        )
        val parquetPath = dir.resolve("data.parquet")
        ParquetWriter.write(
          DatasetPlans.ofColumns(
            Vector(
              WideInput.ints("id", Array(1, 2, 3)),
              WideInput.strings("name", Array("ada", "bob", "cleo")),
            ),
            1,
          ),
          parquetPath,
        )

        val engine = ScarletEngineAccess(baseConf)
        val tables = salesTables
        try
          // Single-threaded baselines, captured once and compared against every concurrent result.
          val scalarSql = "select sum(amount) from sales"
          val rowsSql = "select id, amount from sales where amount > 15"
          val scalarBaseline = engine.scoped(Sql.run(scalarSql, tables)) match
            case QueryResult.Value(Some(total), _) => total
            case QueryResult.Value(None, _) => fail("expected a scalar result")
            case QueryResult.Rows(_) => fail("expected a scalar result")
          val rowsBaseline = engine.scoped(Sql.run(rowsSql, tables)) match
            case QueryResult.Rows(rows) => digest(engine.scoped(rows.collect()))
            case QueryResult.Value(Some(_), _) => fail("expected row results")
            case QueryResult.Value(None, _) => fail("expected a scalar value")
          val typedBaseline = engine.collect(numbers).toSeq.sorted
          val wideBaseline = digest(grouped.collect())
          val countBaseline = engine.count(numbers)
          val batchRowsBaseline = engine.collectColumns(widePairs).map(_.rowCount).sum
          val csvBaseline = digest(CsvReader.read(csvPath, fileSchema).collect())
          val ndjsonBaseline = digest(NdjsonReader.read(ndjsonPath, fileSchema).collect())
          val parquetBaseline = digest(ParquetReader.read(parquetPath, fileSchema).collect())

          val failures = new AtomicReference[Option[Throwable]](None)
          def guard(body: => Unit): Unit =
            try body
            catch case failed: Exception => failures.set(Some(failed))

          val threads = 8
          val rounds = 4
          val pool = Executors.newFixedThreadPool(threads)
          try
            val futures = (0 until threads).map { worker =>
              val job: Runnable = () =>
                guard {
                  (0 until rounds).foreach { round =>
                    (worker + round) % 9 match
                      case 0 =>
                        engine.scoped(Sql.run(scalarSql, tables)) match
                          case QueryResult.Value(Some(total), _) => total shouldBe scalarBaseline
                          case QueryResult.Value(None, _) => fail("expected a scalar result")
                          case QueryResult.Rows(_) => fail("expected a scalar result")
                      case 1 =>
                        engine.scoped(Sql.run(rowsSql, tables)) match
                          case QueryResult.Rows(rows) =>
                            digest(engine.scoped(rows.collect())) shouldBe rowsBaseline
                          case QueryResult.Value(Some(_), _) => fail("expected row results")
                          case QueryResult.Value(None, _) => fail("expected a scalar value")
                      case 2 => engine.collect(numbers).toSeq.sorted shouldBe typedBaseline
                      case 3 => digest(grouped.collect()) shouldBe wideBaseline
                      case 4 => engine.count(numbers) shouldBe countBaseline
                      case 5 =>
                        engine.collectColumns(widePairs).map(_.rowCount).sum shouldBe
                          batchRowsBaseline
                      case 6 =>
                        digest(CsvReader.read(csvPath, fileSchema).collect()) shouldBe csvBaseline
                      case 7 =>
                        digest(NdjsonReader.read(ndjsonPath, fileSchema).collect()) shouldBe
                          ndjsonBaseline
                      case _ =>
                        digest(ParquetReader.read(parquetPath, fileSchema).collect()) shouldBe
                          parquetBaseline
                  }
                }
              pool.submit(job)
            }
            futures.foreach { future =>
              val _ = future.get(120L, TimeUnit.SECONDS)
            }
            withClue(s"worker failure: ${failures.get()}") {
              failures.get().isEmpty shouldBe true
            }
            engine.count(numbers) shouldBe countBaseline
          finally pool.shutdownNow()
        finally engine.close()
      }
    }

  "concurrent spilling queries under a one-byte budget" should
    "match the non-spill baseline and each report its own spill" in {
      withTempDir("scarlet-concurrent-spill") { dir =>
        val groups = Vector(
          DatasetPlans.ofColumns(
            Vector(
              WideInput.ints("k", Array(1, 1, 2, 2)),
              WideInput.ints("v", Array(10, 20, 30, 40)),
            ),
            2,
          ),
          DatasetPlans.ofColumns(
            Vector(
              WideInput.ints("k", Array(3, 3, 4, 4, 5)),
              WideInput.ints("v", Array(50, 60, 70, 80, 90)),
            ),
            2,
          ),
          DatasetPlans.ofColumns(
            Vector(
              WideInput.ints("k", Array(7, 7, 8, 8, 9, 9)),
              WideInput.ints("v", Array(70, 80, 90, 100, 110, 120)),
            ),
            2,
          ),
          DatasetPlans.ofColumns(
            Vector(
              WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7)),
              WideInput.ints("v", Array(5, 4, 3, 2, 1, 0, 9)),
            ),
            2,
          ),
        ).map(_.groupColumns(0, 1))
        // Non-spill baselines, captured before the spill conf is bound.
        val baselines = groups.map(group => digest(group.collect()))

        val failures = new AtomicReference[Option[Throwable]](None)
        def guard(body: => Unit): Unit =
          try body
          catch case failed: Exception => failures.set(Some(failed))

        val slots: Array[AtomicReference[ExecutionMetrics]] =
          Array.fill(groups.size)(new AtomicReference[ExecutionMetrics]())
        EngineConfig.set(spillConf(dir))
        val pool = Executors.newFixedThreadPool(groups.size)
        try
          val futures = groups.zip(baselines).zip(slots).map { case ((group, baseline), slot) =>
            val job: Runnable = () =>
              guard {
                val measured = group.collectMeasured()
                digest(measured.result) shouldBe baseline
                measured.metrics.outputRows shouldBe Some(baseline.length.toLong)
                slot.set(measured.metrics)
              }
            pool.submit(job)
          }
          futures.foreach { future =>
            val _ = future.get(60L, TimeUnit.SECONDS)
          }
          withClue(s"worker failure: ${failures.get()}") {
            failures.get().isEmpty shouldBe true
          }
          val metrics = slots.map(_.get())
          metrics.foreach { metric =>
            metric.queryId.isEmpty shouldBe false
            metric.spillFileCount should be > 0L
            metric.spillByteCount should be > 0L
          }
          metrics.map(_.queryId).distinct should have size groups.size
          SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
        finally
          pool.shutdownNow()
          EngineConfig.set(originalConf)
      }
    }

  "cancelling one in-flight query" should
    "fail only that query, let siblings finish, and keep the engine usable" in {
      val engine = ScarletEngineAccess(baseConf.copy(threadPoolSize = 8))
      val tables = salesTables
      val started = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val slow = DatasetPlans.fromIterable(Seq(1, 2, 3, 4), 2).map { value =>
        val _ = started.countDown()
        val _ = release.await(60L, TimeUnit.SECONDS)
        value
      }
      val token = CancellationToken()
      val cancelled = new AtomicReference[String]("none")
      val pool = Executors.newFixedThreadPool(4)
      try
        val cancelJob: Runnable = () =>
          cancelled.set(
            try
              val _ = engine.collect(slow, QueryOptions(cancellation = Some(token)))
              "no-throw"
            catch case _: CancellationException => "cancelled",
          )
        val cancelFuture = pool.submit(cancelJob)
        started.await(60L, TimeUnit.SECONDS) shouldBe true

        // Siblings run and finish while the cancelled query is still in flight.
        val countJob: Callable[Long] = () => engine.count(numbers)
        val collectJob: Callable[Seq[Int]] = () => engine.collect(numbers).toSeq.sorted
        val sqlJob: Callable[Long] = () =>
          engine.scoped(Sql.run("select count(*) from sales", tables)) match
            case QueryResult.Value(Some(total), _) => total
            case QueryResult.Value(None, _) => fail("expected a scalar result")
            case QueryResult.Rows(_) => fail("expected a scalar result")
        val countFuture = pool.submit(countJob)
        val collectFuture = pool.submit(collectJob)
        val sqlFuture = pool.submit(sqlJob)
        countFuture.get(60L, TimeUnit.SECONDS) shouldBe 5L
        collectFuture.get(60L, TimeUnit.SECONDS) shouldBe Seq(3, 4, 5, 6, 7)
        sqlFuture.get(60L, TimeUnit.SECONDS) shouldBe 3L

        token.cancel()
        release.countDown()
        val _ = cancelFuture.get(60L, TimeUnit.SECONDS)
        cancelled.get() shouldBe "cancelled"

        // The engine stays usable after the cancellation.
        engine.count(numbers) shouldBe 5L
      finally
        release.countDown()
        pool.shutdownNow()
        engine.close()
    }

  "concurrent measured actions of different shapes" should
    "keep query ids, row counts, and spill counters separate" in {
      withTempDir("scarlet-concurrent-metrics") { dir =>
        val spillingA = DatasetPlans
          .ofColumns(
            Vector(
              WideInput.ints("k", Array(1, 1, 2, 2)),
              WideInput.ints("v", Array(10, 20, 30, 40)),
            ),
            2,
          )
          .groupColumns(0, 1)
        val spillingB = DatasetPlans
          .ofColumns(
            Vector(
              WideInput.ints("k", Array(5, 5, 6, 6, 7)),
              WideInput.ints("v", Array(50, 60, 70, 80, 90)),
            ),
            2,
          )
          .groupColumns(0, 1)
        val plain = numbers
        val baselineA = digest(spillingA.collect())
        val baselineB = digest(spillingB.collect())
        val baselinePlain = plain.collect().toSeq.sorted
        val countBaseline = numbers.count()

        val failures = new AtomicReference[Option[Throwable]](None)
        def guard(body: => Unit): Unit =
          try body
          catch case failed: Exception => failures.set(Some(failed))

        val slotA = new AtomicReference[ExecutionMetrics]()
        val slotB = new AtomicReference[ExecutionMetrics]()
        val slotPlain = new AtomicReference[ExecutionMetrics]()
        val slotCount = new AtomicReference[ExecutionMetrics]()
        EngineConfig.set(spillConf(dir))
        val pool = Executors.newFixedThreadPool(4)
        try
          val jobA: Runnable = () =>
            guard {
              val measured = spillingA.collectMeasured()
              digest(measured.result) shouldBe baselineA
              measured.metrics.outputRows shouldBe Some(2L)
              measured.metrics.spillFileCount should be > 0L
              measured.metrics.spillByteCount should be > 0L
              slotA.set(measured.metrics)
            }
          val jobB: Runnable = () =>
            guard {
              val measured = spillingB.collectMeasured()
              digest(measured.result) shouldBe baselineB
              measured.metrics.outputRows shouldBe Some(3L)
              measured.metrics.spillFileCount should be > 0L
              measured.metrics.spillByteCount should be > 0L
              slotB.set(measured.metrics)
            }
          val jobPlain: Runnable = () =>
            guard {
              val measured = plain.collectMeasured()
              measured.result.toSeq.sorted shouldBe baselinePlain
              measured.metrics.outputRows shouldBe Some(5L)
              measured.metrics.spillFileCount shouldBe 0L
              slotPlain.set(measured.metrics)
            }
          val jobCount: Runnable = () =>
            guard {
              val measured = numbers.countMeasured()
              measured.result shouldBe countBaseline
              measured.metrics.outputRows.isEmpty shouldBe true
              slotCount.set(measured.metrics)
            }
          val futures = Vector(
            pool.submit(jobA),
            pool.submit(jobB),
            pool.submit(jobPlain),
            pool.submit(jobCount),
          )
          futures.foreach { future =>
            val _ = future.get(60L, TimeUnit.SECONDS)
          }
          withClue(s"worker failure: ${failures.get()}") {
            failures.get().isEmpty shouldBe true
          }
          val ids =
            Vector(slotA.get(), slotB.get(), slotPlain.get(), slotCount.get()).map(_.queryId)
          ids.foreach(id => id.isEmpty shouldBe false)
          ids.distinct should have size 4
          slotPlain.get().spillFileCount shouldBe 0L
          slotCount.get().spillFileCount shouldBe 0L
          SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
        finally
          pool.shutdownNow()
          EngineConfig.set(originalConf)
      }
    }

  "the Java facade on one shared engine" should
    "run concurrent counts and collects that match the baseline" in {
      val engine = JavaEngine.create()
      val table = Table
        .builder()
        .int32("n", Array(3, 1, 4, 1, 5))
        .utf8("s", Array("a", "b", "c", "d", "e"))
        .build()
      val countBaseline = engine.count(table)
      val rowsBaseline = rowDigest(engine.collect(table))
      val failures = new AtomicReference[Option[Throwable]](None)
      def guard(body: => Unit): Unit =
        try body
        catch case failed: Exception => failures.set(Some(failed))
      val pool = Executors.newFixedThreadPool(4)
      try
        val futures = (0 until 4).map { _ =>
          val job: Runnable = () =>
            guard {
              (0 until 3).foreach { _ =>
                engine.count(table) shouldBe countBaseline
                rowDigest(engine.collect(table)) shouldBe rowsBaseline
              }
            }
          pool.submit(job)
        }
        futures.foreach { future =>
          val _ = future.get(60L, TimeUnit.SECONDS)
        }
        withClue(s"worker failure: ${failures.get()}") {
          failures.get().isEmpty shouldBe true
        }
        engine.isClosed() shouldBe false
      finally
        pool.shutdownNow()
        engine.close()
    }

  private def numbers: Dataset[Int] =
    DatasetPlans.fromIterable(Seq(1, 2, 3, 4, 5, 6), 2).map(_ + 1).filter(_ > 2)

  private def widePairs: Dataset[CoreRow] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 2, 2)),
        WideInput.ints("v", Array(10, 20, 30, 40)),
      ),
      2,
    )

  private def grouped: Dataset[CoreRow] = widePairs.groupColumns(0, 1)

  private def salesTables: Map[String, Dataset[CoreRow]] =
    Map(
      "sales" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3)),
          WideInput.ints("amount", Array(10, 20, 30)),
        ),
        2,
      ),
    )

  private def baseConf: EngineConfig =
    originalConf.copy(
      columnarExecution = true,
      columnarBatchSize = 64,
      threadPoolSize = 4,
      defaultPartitions = 2,
      spillEnabled = false,
    )

  private def spillConf(dir: Path): EngineConfig =
    originalConf.copy(
      columnarExecution = true,
      columnarBatchSize = 1024,
      threadPoolSize = 2,
      defaultPartitions = 4,
      spillEnabled = true,
      spillBudgetBytes = 1L,
      spillDirectory = dir.toString,
      spillMaxFiles = SpillStore.DefaultMaxFiles,
      spillMaxBytes = SpillStore.DefaultMaxBytes,
      spillFanIn = 8,
    )

  private def digest(rows: Iterable[CoreRow]): Vector[String] =
    rows.map(row => row.cells.map(cellText).mkString(",")).toVector.sorted

  private def cellText(cell: Cell): String =
    cell match
      case Cell.Int32(value) => s"i$value"
      case Cell.Int64(value) => s"l$value"
      case Cell.Float64(value) => s"d$value"
      case Cell.Float32(value) => s"f$value"
      case Cell.Bool(value) => s"b$value"
      case Cell.Utf8(value) => s"s$value"
      case Cell.Date(days) => s"D$days"
      case Cell.Timestamp(micros) => s"t$micros"
      case Cell.Time(micros) => s"T$micros"
      case Cell.Binary(value) => s"B${value.toString}"
      case Cell.Uuid(msb, lsb) => s"U$msb.$lsb"
      case Cell.Decimal(p, s, value) => s"p$p.$s.$value"
      case Cell.WideDecimal(p, s, value) => s"p$p.$s.$value"
      case Cell.Struct(row) => row.cells.map(cellText).mkString("S(", ",", ")")
      case Cell.List(values) => values.map(cellText).mkString("L(", ",", ")")
      case Cell.Map(entries) =>
        entries.map((key, held) => s"${cellText(key)}=${cellText(held)}").mkString("M(", ",", ")")
      case Cell.Null => "n"

  private def rowDigest(rows: Array[JavaRow]): Vector[String] =
    rows.map(row => row.values().toVector.map(boxText).mkString(",")).toVector.sorted

  private def boxText(value: Object): String =
    value match
      case boxed: Integer => s"i${boxed.intValue()}"
      case boxed: java.lang.Long => s"l${boxed.longValue()}"
      case boxed: java.lang.Double => s"d${boxed.doubleValue()}"
      case boxed: java.lang.Float => s"f${boxed.floatValue()}"
      case boxed: java.lang.Boolean => s"b${boxed.booleanValue()}"
      case boxed: String => s"s$boxed"
      case _ => "?"

  private def withTempDir(prefix: String)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory(prefix)
    try body(dir)
    finally
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      Files.list(dir).forEach((path: Path) => Files.deleteIfExists(path))
      Files.deleteIfExists(dir)
