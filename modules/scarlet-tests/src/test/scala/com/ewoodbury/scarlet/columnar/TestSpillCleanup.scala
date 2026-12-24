package com.ewoodbury.scarlet.columnar
import java.nio.file.{Files, Path}
import java.util.concurrent.CountDownLatch

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, ExecutionService, JobScope}
import com.ewoodbury.scarlet.core.{Row, WideInput}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Pins that the spill directory holds no `.spill` or `.tmp` file after a successful spilling
 * query, a query whose user function fails once files were published, a query whose thread is
 * interrupted, a spill cap trip, and a write that fails part-way. Each test uses a dedicated temp
 * directory and turns spill on only inside the test; [[ConfLifecycle]] is not used here because
 * the directory must exist before the conf points at it.
 */
class TestSpillCleanup extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  override def afterEach(): Unit =
    EngineConfig.set(originalConf)
    ()

  "a successful spilling query" should "leave no file behind" in {
    withTempDir { dir =>
      withConf(dir, columnar = false) {
        val staged = ExecutionService.get.executePartitions(numbers.groupColumns(0, 1).plan)
        staged.nonEmpty shouldBe true
        ColumnMetrics.spillFileCount should be > 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }
  }

  "a user function that fails after files were published" should "leave no file behind" in {
    withTempDir { dir =>
      withConf(dir, columnar = true) {
        val planned = numbers
          .groupColumns(0, 1)
          .mapPartitions[Row] { _ =>
            throw new IllegalArgumentException("user function failed")
          }
        an[IllegalArgumentException] should be thrownBy planned.collect()
        // The group kernel published spill files while the query ran; the failed user function
        // must leave the directory empty once the job is released.
        ColumnMetrics.spillFileCount should be > 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }
  }

  "a query whose thread is interrupted" should "leave no file behind" in {
    withTempDir { dir =>
      withConf(dir, columnar = true) {
        val planned = numbers.groupColumns(0, 1).mapPartitions { rows =>
          Thread.currentThread().interrupt()
          // The interrupt flag makes this await throw immediately.
          val _ = new CountDownLatch(1).await()
          rows
        }
        val outcome: Either[InterruptedException, Iterable[Row]] =
          try Right[InterruptedException, Iterable[Row]](planned.collect())
          catch
            case thrown: InterruptedException =>
              Left[InterruptedException, Iterable[Row]](thrown)
        val _ = Thread.interrupted()
        outcome.isLeft shouldBe true
        ColumnMetrics.spillFileCount should be > 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }
  }

  "a query that trips the spill file cap" should "leave no file behind" in {
    withTempDir { dir =>
      withConf(dir, columnar = false, maxFiles = 1) {
        val caught = intercept[Throwable] {
          val _ = ExecutionService.get.executePartitions(numbers.groupColumns(0, 1).plan)
        }
        chainMessages(caught) should include("maxFiles cap is 1")
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }
  }

  "a query that trips the spill byte cap" should "leave no file behind" in {
    withTempDir { dir =>
      withConf(dir, columnar = false, maxBytes = 8L) {
        val caught = intercept[Throwable] {
          val _ = ExecutionService.get.executePartitions(numbers.groupColumns(0, 1).plan)
        }
        chainMessages(caught) should include("maxBytes cap is 8")
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }
  }

  "a streaming write that fails part-way" should "remove the temp file while the store is open" in {
    withTempDir { dir =>
      val store = SpillStore.open(dir)
      try
        an[IllegalArgumentException] should be thrownBy
          store.writeStreaming(Vector(LogicalType.Int32)) { writer =>
            writer.write(intBatch(Seq(1, 2, 3)))
            throw new IllegalArgumentException("write failed part-way")
          }
        // The store is still open, so only the write path itself could have cleaned up.
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      finally store.close()
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
    }
  }

  "a store close" should "abort an unfinished writer" in {
    withTempDir { dir =>
      val store = SpillStore.open(dir)
      val writer = store.openWriter(IndexedSeq(LogicalType.Int32))
      writer.write(intBatch(Seq(1)))
      SpillStore.listForTest(dir).exists(_.getFileName.toString.endsWith(".tmp")) shouldBe true
      store.close()
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
    }
  }

  "a store left open under a failed job" should "be released with its files" in {
    withTempDir { dir =>
      val jobId = 4242L
      val boom = new IllegalArgumentException("user function failed")
      val thrown: Option[IllegalArgumentException] =
        try
          JobScope.using[Unit](jobId) {
            val store = SpillStore.open(dir)
            val _ = store.write(Vector(intBatch(Seq(1, 2, 3))))
            SpillStore.listForTest(dir).nonEmpty shouldBe true
            throw boom
          }
          None
        catch case caught: IllegalArgumentException => Some(caught)
      thrown shouldBe Some(boom)
      // The file outlives the failed body until the job is released.
      SpillStore.listForTest(dir).nonEmpty shouldBe true
      SpillStore.releaseJob(jobId)
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
    }
  }

  private def numbers: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "k",
          Array(1, 1, 0, 2, 2, 3, -1, 2),
          Array(true, true, false, true, true, true, true, true),
        ),
        WideInput.ints("q", Array(10, 0, 7, 4, 8, 1, 9, 5)),
      ),
      4,
    )

  private def intBatch(values: Seq[Int]): ColumnBatch =
    val column = Int32Column.of(values.toArray, Validity.allValid(values.length), values.length)
    new ColumnBatch(Vector(LogicalType.Int32), Vector(column), values.length)

  private def withTempDir(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-spill-cleanup")
    try body(dir)
    finally
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      Files.deleteIfExists(dir)

  private def withConf(
      dir: Path,
      columnar: Boolean,
      maxFiles: Int = SpillStore.DefaultMaxFiles,
      maxBytes: Long = SpillStore.DefaultMaxBytes,
      budget: Long = 64L,
  )(body: => Unit): Unit =
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = columnar,
        columnarBatchSize = 1024,
        threadPoolSize = 2,
        defaultPartitions = 4,
        spillEnabled = true,
        spillBudgetBytes = budget,
        spillDirectory = dir.toString,
        spillMaxFiles = maxFiles,
        spillMaxBytes = maxBytes,
        spillFanIn = 8,
      ),
    )
    try ColumnMetrics.withSink(new CountingSink) { body }
    finally
      EngineConfig.set(originalConf)
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      Files.deleteIfExists(dir)

  /** Messages of the whole cause chain, so a wrapped cap failure still matches. */
  private def chainMessages(thrown: Throwable): String =
    val own = Option(thrown.getMessage).getOrElse("")
    Option(thrown.getCause) match
      case Some(cause) => own + "\n" + chainMessages(cause)
      case None => own
