package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicReference


import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.{ColumnBatch, Int32Column, LogicalType, SpillStore, Validity}
import com.ewoodbury.scarlet.core.{PartitionId, ScarletConf}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.api.ShuffleService.ShuffleData
import com.ewoodbury.scarlet.runtime.local.{LocalBroadcastService, LocalShuffleService}

/**
 * After each public job, including a failed one, shuffle, broadcast, and leftover spill tagged
 * with that job are gone.
 */
class TestJobCleanup extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(original.copy(columnarExecution = true, threadPoolSize = 2))
    shuffleService.clear()
    broadcastService.clear()

  override def afterEach(): Unit =
    shuffleService.clear()
    broadcastService.clear()
    ScarletConf.set(original)
    ()

  it should "leave storedCount at zero after N shuffle jobs" in {
    Vector.range(0, 8).foreach { round =>
      val rows = DistCollection[(Int, Int)]((0 until 32).map(value => (value % 4, value + round)), 2)
      rows.reduceByKey[Int, Int](_ + _).collect().size should be > 0
    }
    shuffleStored shouldBe 0
  }

  it should "leave storedCount at zero after a job that shuffles and then fails" in {
    val failed = intercept[RuntimeException] {
      DistCollection(Seq[(Int, Int)]((1, 1), (1, 2), (2, 3)), 2)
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
