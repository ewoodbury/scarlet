package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{CountDownLatch, TimeUnit}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.{
  ColumnBatch,
  Int32Column,
  LogicalType,
  SpillStore,
  Validity,
}
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{BroadcastId, Partition, PartitionId, ShuffleId}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.api.ShuffleService.ShuffleData
import com.ewoodbury.scarlet.runtime.api.{BroadcastService, Partitioner, ShuffleService}
import com.ewoodbury.scarlet.runtime.local.{LocalBroadcastService, LocalShuffleService}

/**
 * After each public job, including a failed one, shuffle, broadcast, and leftover spill tagged
 * with that job are gone.
 */
class TestJobCleanup extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(original.copy(columnarExecution = true, threadPoolSize = 2))
    shuffleService.clear()
    broadcastService.clear()

  override def afterEach(): Unit =
    shuffleService.clear()
    broadcastService.clear()
    EngineConfig.set(original)
    ()

  it should "leave storedCount at zero after N shuffle jobs" in {
    Vector.range(0, 8).foreach { round =>
      val rows =
        DatasetPlans.fromIterable((0 until 32).map(value => (value % 4, value + round)), 2)
      rows.reduceByKey[Int, Int](_ + _).collect().size should be > 0
    }
    shuffleStored shouldBe 0
  }

  it should "leave storedCount at zero after a job that shuffles and then fails" in {
    val failed = intercept[RuntimeException] {
      DatasetPlans
        .fromIterable(Seq[(Int, Int)]((1, 1), (1, 2), (2, 3)), 2)
        .reduceByKey[Int, Int](_ + _)
        .map { (pair: (Int, Int)) =>
          if pair._1 > 0 then throw new RuntimeException("job-cleanup-fail")
          pair
        }
        .collect()
    }
    failed.getMessage shouldBe "job-cleanup-fail"
    shuffleStored shouldBe 0
  }

  it should "release broadcasts after N jobs, including a failure" in {
    Vector.range(0, 4).foreach { _ =>
      QueryContext.run(QueryContext.compatibility) { query =>
        val _ = query.broadcast.broadcast(Seq(1, 2, 3))
        broadcastStored should be > 0
      }
      broadcastStored shouldBe 0
    }

    val failed = intercept[RuntimeException] {
      QueryContext.run[Unit](QueryContext.compatibility) { query =>
        val _ = query.broadcast.broadcast(Seq(4, 5))
        throw new RuntimeException("broadcast-cleanup-fail")
      }
    }
    failed.getMessage shouldBe "broadcast-cleanup-fail"
    broadcastStored shouldBe 0
  }

  it should "close leftover spill files after a job, including a failure" in {
    withDir { dir =>
      QueryContext.run(QueryContext.compatibility) { _ =>
        val store = SpillStore.open(dir)
        val _ = store.write(Vector(intBatch(Seq(1, 2, 3))))
        SpillStore.listForTest(dir).isEmpty shouldBe false
      }
      SpillStore.listForTest(dir).isEmpty shouldBe true

      val failed = intercept[RuntimeException] {
        QueryContext.run[Unit](QueryContext.compatibility) { _ =>
          val store = SpillStore.open(dir)
          val _ = store.write(Vector(intBatch(Seq(4, 5))))
          throw new RuntimeException("spill-cleanup-fail")
        }
      }
      failed.getMessage shouldBe "spill-cleanup-fail"
      SpillStore.listForTest(dir).isEmpty shouldBe true
    }
  }

  it should "tag a shuffle write from a morsel worker and release it with the job" in {
    QueryContext.run(QueryContext.compatibility) { query =>
      val written = query.mapMorsels(Vector(1), 1) { (_, _) =>
        query.shuffle.write(onePartition)
      }
      written.size shouldBe 1
      shuffleStored should be > 0
    }
    shuffleStored shouldBe 0
  }

  it should "not release another in-flight job's shuffle" in {
    val started = new CountDownLatch(2)
    val firstDone = new CountDownLatch(1)
    val leftover = new AtomicReference[Option[Int]](None)
    val first = new Thread(
      () => {
        QueryContext.run(QueryContext.compatibility) { query =>
          val _ = query.shuffle.write(onePartition)
          started.countDown()
          val _ = started.await(5, TimeUnit.SECONDS)
        }
        firstDone.countDown()
      },
      "job-cleanup-first",
    )
    val second = new Thread(
      () => {
        QueryContext.run(QueryContext.compatibility) { query =>
          val _ = query.shuffle.write(onePartition)
          started.countDown()
          val _ = started.await(5, TimeUnit.SECONDS)
          val _ = firstDone.await(5, TimeUnit.SECONDS)
          leftover.set(Some(shuffleStored))
        }
      },
      "job-cleanup-second",
    )
    first.start()
    second.start()
    first.join(TimeUnit.SECONDS.toMillis(10))
    second.join(TimeUnit.SECONDS.toMillis(10))
    leftover.get() shouldBe Some(1)
    shuffleStored shouldBe 0
  }

  it should "leave an untagged write in place until clear" in {
    val _ = shuffleService.write(onePartition)
    shuffleStored shouldBe 1
    QueryContext.run(QueryContext.compatibility) { query =>
      val _ = query.shuffle.write(onePartition)
    }
    shuffleStored shouldBe 1
    shuffleService.clear()
    shuffleStored shouldBe 0
  }

  it should "keep releasing broadcast and spill when shuffle release throws" in {
    withDir { dir =>
      val broadcasts = new AtomicInteger(0)
      val runtime = ScarletRuntime.get.copy(
        shuffle = throwingShuffle("shuffle-release-fail"),
        broadcast = countingBroadcast(broadcasts),
      )
      val failed = intercept[RuntimeException] {
        QueryContext.run(QueryContext.of(EngineConfig.get, runtime)) { _ =>
          val store = SpillStore.open(dir)
          val _ = store.write(Vector(intBatch(Seq(1, 2, 3))))
          SpillStore.listForTest(dir).isEmpty shouldBe false
          1
        }
      }
      failed.getMessage shouldBe "shuffle-release-fail"
      broadcasts.get() shouldBe 1
      SpillStore.listForTest(dir).isEmpty shouldBe true
    }
  }

  it should "suppress a release error on the body's exception" in {
    val runtime = ScarletRuntime.get.copy(shuffle = throwingShuffle("shuffle-release-fail"))
    val failed = intercept[RuntimeException] {
      QueryContext.run[Unit](QueryContext.of(EngineConfig.get, runtime)) { _ =>
        throw new RuntimeException("body-fail")
      }
    }
    failed.getMessage shouldBe "body-fail"
    failed.getSuppressed.toVector.map(_.getMessage) shouldBe Vector("shuffle-release-fail")
  }

  it should "release the job when the body throws an Error" in {
    val failed = intercept[JobCleanupError] {
      QueryContext.run[Unit](QueryContext.compatibility) { query =>
        val _ = query.broadcast.broadcast(Seq(1, 2, 3))
        throw JobCleanupError("job-cleanup-error")
      }
    }
    failed.getMessage shouldBe "job-cleanup-error"
    broadcastStored shouldBe 0
  }

  it should "suppress a release error on the body's Error" in {
    val runtime = ScarletRuntime.get.copy(shuffle = throwingShuffle("shuffle-release-fail"))
    val failed = intercept[JobCleanupError] {
      QueryContext.run[Unit](QueryContext.of(EngineConfig.get, runtime)) { _ =>
        throw JobCleanupError("job-cleanup-error")
      }
    }
    failed.getMessage shouldBe "job-cleanup-error"
    failed.getSuppressed.toVector.map(_.getMessage) shouldBe Vector("shuffle-release-fail")
  }

  private def shuffleService: LocalShuffleService =
    ScarletRuntime.get.shuffle match
      case local: LocalShuffleService => local
      case other => fail(s"expected the local shuffle, found $other")

  private def broadcastService: LocalBroadcastService =
    ScarletRuntime.get.broadcast match
      case local: LocalBroadcastService => local
      case other => fail(s"expected the local broadcast, found $other")

  private def shuffleStored: Int = shuffleService.storedCount

  private def broadcastStored: Int = broadcastService.storedCount

  private def onePartition: ShuffleData[Int, Int] =
    ShuffleData(Map(PartitionId(0) -> Seq((1, 2))))

  private def intBatch(values: Seq[Int]): ColumnBatch =
    val column = Int32Column.of(values.toArray, Validity.allValid(values.length), values.length)
    new ColumnBatch(Vector(LogicalType.Int32), Vector(column), values.length)

  private def withDir(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-job-cleanup")
    try body(dir)
    finally
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      val _ = Files.deleteIfExists(dir)

  private def throwingShuffle(message: String): ShuffleService =
    new ShuffleService:
      def partitionByKey[K, V](
          data: Seq[Partition[(K, V)]],
          numPartitions: Int,
          partitioner: Partitioner,
      ): ShuffleService.ShuffleData[K, V] =
        ShuffleService.ShuffleData(Map.empty)

      def write[K, V](shuffleData: ShuffleService.ShuffleData[K, V]): ShuffleId = ShuffleId(0)

      def readPartition[K, V](id: ShuffleId, partitionId: PartitionId): Partition[(K, V)] =
        Partition(Seq.empty)

      def partitionCount(id: ShuffleId): Int = 0

      def clear(): Unit = ()

      override def releaseJob(jobId: Long): Unit =
        throw new RuntimeException(message)

  private def countingBroadcast(released: AtomicInteger): BroadcastService =
    new BroadcastService:
      def broadcast[T](data: Seq[T]): BroadcastId = BroadcastId(0)

      def getBroadcast[T](id: BroadcastId): Seq[T] = Seq.empty[T]

      def clear(): Unit = ()

      override def releaseJob(jobId: Long): Unit =
        val _ = released.incrementAndGet()

/**
 * Test-only [[Error]] used to prove [[QueryContext.run]] releases when the body throws an Error.
 */
final class JobCleanupError(message: String) extends Error(message)
