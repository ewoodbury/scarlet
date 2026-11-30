package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.{
  ClosedKernelRefusal,
  ColumnMetrics,
  ColumnarFallback,
  NoOpSink,
}
import com.ewoodbury.scarlet.core.{ScarletConf, WideInput}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * A user `ClassCastException` is not a decline. `ColumnarFallback` still falls back to the row
 * path. Wide column operators have no user lambdas; a `filter` on a wide collection is a typed row
 * function and is covered here too.
 */
class TestColumnarDecline extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(
      original.copy(
        columnarExecution = true,
        columnarBatchSize = 8192,
        threadPoolSize = 1,
        defaultShufflePartitions = 2,
        spillEnabled = false,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    ColumnMetrics.restore(NoOpSink)
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(original)
    ()

  "ColumnarFallback" should "not be a ClassCastException" in {
    classOf[ClassCastException].isAssignableFrom(classOf[ColumnarFallback]) shouldBe false
    classOf[ColumnarFallback].isAssignableFrom(classOf[ClassCastException]) shouldBe false
    classOf[ClassCastException].isAssignableFrom(classOf[ClosedKernelRefusal]) shouldBe false
    new ColumnarFallback("decline") should not be a[ClassCastException]
  }

  "a user ClassCastException in a typed filter" should "propagate and not rerun on rows" in {
    val hits = new AtomicInteger
    val filtered = DistCollection(Seq(1, 2, 3), 1).filter { value =>
      hits.incrementAndGet()
      if (value == 2) then throw new ClassCastException("user")
      value > 0
    }
    ColumnarPlanner.lower(filtered.plan).map(_.shape) shouldBe Some("Filter(Scan)")
    val thrown = intercept[ClassCastException] {
      filtered.collect()
    }
    thrown.getMessage shouldBe "user"
    thrown should not be a[ColumnarFallback]
    // A silent row rerun would call the predicate again from the start (2 + 2).
    hits.get() shouldBe 2
  }

  it should "propagate from tryRun, tryCount, and tryTake rather than returning None" in {
    val filtered = DistCollection(Seq(1, 2, 3), 1).filter { value =>
      if (value == 2) then throw new ClassCastException("user")
      true
    }
    val fromRun = intercept[ClassCastException] {
      ColumnarPlanner.tryRun(filtered.plan)
    }
    fromRun.getMessage shouldBe "user"
    fromRun should not be a[ColumnarFallback]
    intercept[ClassCastException] {
      ColumnarPlanner.tryCount(filtered.plan)
    }.getMessage shouldBe "user"
    intercept[ClassCastException] {
      ColumnarPlanner.tryTake(filtered.plan, 3)
    }.getMessage shouldBe "user"
  }

  "a user ClassCastException in a typed map" should "propagate and not rerun on rows" in {
    val hits = new AtomicInteger
    val mapped = DistCollection(Seq(1, 2, 3), 1).map { value =>
      hits.incrementAndGet()
      if (value == 2) then throw new ClassCastException("user")
      value + 1
    }
    ColumnarPlanner.lower(mapped.plan).map(_.shape) shouldBe Some("Project(Scan)")
    val thrown = intercept[ClassCastException] {
      mapped.collect()
    }
    thrown.getMessage shouldBe "user"
    thrown should not be a[ColumnarFallback]
    hits.get() shouldBe 2
  }

  "a user ClassCastException on a wide collection" should "propagate from a row filter" in {
    val hits = new AtomicInteger
    val source = DistCollection.ofColumns(
      Vector(WideInput.ints("k", Array(1, 2, 3))),
      1,
    )
    val filtered = source.filter { row =>
      hits.incrementAndGet()
      if (row.cells.nonEmpty) then throw new ClassCastException("user")
      true
    }
    val thrown = intercept[ClassCastException] {
      filtered.collect()
    }
    thrown.getMessage shouldBe "user"
    thrown should not be a[ColumnarFallback]
    hits.get() should be >= 1
  }

  "a deliberate ColumnarFallback" should "still fall back to the row path" in {
    val hits = new AtomicInteger
    val mapped = DistCollection(Seq(1, 2, 3), 1).map { value =>
      hits.incrementAndGet()
      value.toString
    }
    ColumnarPlanner.tryRun(mapped.plan).shouldBeEmpty
    hits.get() shouldBe 0
    mapped.collect() shouldBe Seq("1", "2", "3")
    hits.get() shouldBe 3
  }

  it should "still decline a type-changing pair map from tryGroupedSum" in {
    val source = DistCollection(Seq(1 -> 4, 2 -> 5), 1)
    val widened = source.map { case (key, value) => (key.toLong, value) }
    ColumnarPlanner.lower(widened.plan).map(_.shape) shouldBe Some("Project(Scan)")
    ColumnarPlanner.tryRun(widened.plan).shouldBeEmpty
    ColumnarPlanner.tryGroupedSum(widened.plan).shouldBeEmpty
    widened.collect() shouldBe Seq((1L, 4), (2L, 5))
  }
