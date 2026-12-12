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
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Null",
  ),
)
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
    ColumnarPlanner.lower(mapped.plan).map(_.shape) shouldBe Some("Pipeline1(Scan)")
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
    hits.get() shouldBe 1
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

  it should "decline a mixed-type source at encode time and still fall back" in {
    // Classification uses the first cell, so lower accepts Filter(Scan). Encode then throws
    // ColumnarFallback, and the narrowed catch returns None.
    val rows = Seq[Any](1, "a", 3)
    val expected = Seq[Any](1, "a", 3)
    val filtered = DistCollection(rows, 1).filter((_: Any) => true)
    ColumnarPlanner.lower(filtered.plan).map(_.shape) shouldBe Some("Filter(Scan)")
    ColumnarPlanner.tryRun(filtered.plan).shouldBeEmpty
    ColumnarPlanner.tryCount(filtered.plan).shouldBeEmpty
    ColumnarPlanner.tryTake(filtered.plan, 3).shouldBeEmpty
    filtered.collect() shouldBe expected
    filtered.count() shouldBe 3L
    filtered.take(3) shouldBe expected.toList
    DistCollection(rows, 1).distinct().collect().toSet shouldBe expected.toSet
  }

  "a mixed-type source" should "fall back for each scalar kind and action" in {
    def check[A](rows: Seq[A], expected: Seq[A]): Unit =
      val filtered = DistCollection(rows, 1).filter((_: A) => true)
      ColumnarPlanner.lower(filtered.plan).isDefined shouldBe true
      ColumnarPlanner.tryRun(filtered.plan).shouldBeEmpty
      filtered.collect() shouldBe expected
      filtered.count() shouldBe expected.size.toLong
      filtered.take(expected.size) shouldBe expected.toList
      DistCollection(rows, 1).distinct().collect().toSet shouldBe expected.toSet

    check(Seq[Any](1, 2L), Seq[Any](1, 2L))
    check(Seq[Any](1L, 2), Seq[Any](1L, 2))
    check(Seq[Any](1.0, 2), Seq[Any](1.0, 2))
    check(Seq[Any]("a", 2), Seq[Any]("a", 2))
    check(Seq[Any](1.0f, 2), Seq[Any](1.0f, 2))
    check(Seq[Any](true, 1), Seq[Any](true, 1))
  }

  it should "fall back for mixed int pairs" in {
    val rows = Seq[Any]((1, 2), (3L, 4L))
    val filtered = DistCollection(rows, 1).filter((_: Any) => true)
    ColumnarPlanner.lower(filtered.plan).isDefined shouldBe true
    ColumnarPlanner.tryRun(filtered.plan).shouldBeEmpty
    filtered.collect() shouldBe rows
    val stringKey = Seq[Any]((1, 2), ("x", 4))
    DistCollection(stringKey, 1).filter((_: Any) => true).collect() shouldBe stringKey
  }

  it should "fall back when a later pair row is not a Tuple2" in {
    def check(rows: Seq[Any]): Unit =
      val filtered = DistCollection(rows, 1).filter((_: Any) => true)
      ColumnarPlanner.lower(filtered.plan).isDefined shouldBe true
      ColumnarPlanner.tryRun(filtered.plan).shouldBeEmpty
      ColumnarPlanner.tryCount(filtered.plan).shouldBeEmpty
      ColumnarPlanner.tryTake(filtered.plan, rows.size).shouldBeEmpty
      filtered.collect() shouldBe rows
      filtered.count() shouldBe rows.size.toLong
      filtered.take(rows.size) shouldBe rows.toList

    check(Seq[Any]((1, 2), "x"))
    check(Seq[Any]((1, 2), (3, 4, 5)))
    check(Seq[Any]((1L, 2L), "x"))
  }

  it should "fall back when a later pair row is a non-Tuple2 Product2" in {
    def check(rows: Seq[Any]): Unit =
      val filtered = DistCollection(rows, 1).filter((_: Any) => true)
      ColumnarPlanner.lower(filtered.plan).isDefined shouldBe true
      ColumnarPlanner.tryRun(filtered.plan).shouldBeEmpty
      ColumnarPlanner.tryCount(filtered.plan).shouldBeEmpty
      ColumnarPlanner.tryTake(filtered.plan, rows.size).shouldBeEmpty
      filtered.collect() shouldBe rows
      filtered.count() shouldBe rows.size.toLong
      filtered.take(rows.size) shouldBe rows.toList

    check(Seq[Any]((1, 2), CP(3, 4)))
    check(Seq[Any]((1L, 2L), CPL(3L, 4L)))
  }

  it should "decline a later null in an int or long source and keep the null" in {
    val ints = Seq[Any](1, null, 3)
    val intFiltered = DistCollection(ints, 1).filter((_: Any) => true)
    ColumnarPlanner.lower(intFiltered.plan).isDefined shouldBe true
    ColumnarPlanner.tryRun(intFiltered.plan).shouldBeEmpty
    intFiltered.collect() shouldBe ints

    val longs = Seq[Any](1L, null)
    val longFiltered = DistCollection(longs, 1).filter((_: Any) => true)
    ColumnarPlanner.lower(longFiltered.plan).isDefined shouldBe true
    ColumnarPlanner.tryRun(longFiltered.plan).shouldBeEmpty
    longFiltered.collect() shouldBe longs
  }

  "a user IllegalArgumentException in a typed filter" should "propagate and not rerun on rows" in {
    val hits = new AtomicInteger
    val filtered = DistCollection(Seq(1, 2, 3), 1).filter { value =>
      hits.incrementAndGet()
      if (value == 2) then throw new IllegalArgumentException("user")
      value > 0
    }
    val thrown = intercept[IllegalArgumentException] {
      filtered.collect()
    }
    thrown.getMessage shouldBe "user"
    thrown should not be a[ColumnarFallback]
    hits.get() shouldBe 2
  }

  "a user IllegalArgumentException on a mixed join" should "propagate and not rerun on rows" in {
    val hits = new AtomicInteger
    val left = DistCollection(Seq(1 -> 2, 3 -> 4, 5 -> 6), 1).filter { case (key, _) =>
      hits.incrementAndGet()
      if (key == 3) then throw new IllegalArgumentException("user")
      true
    }
    val right = DistCollection(Seq(1 -> 9, 3 -> 9), 1).flatMap(pair => Seq(pair))
    ColumnarPlanner.lower(left.join(right).plan).shouldBeEmpty
    val thrown = intercept[IllegalArgumentException] {
      left.join(right).collect()
    }
    thrown.getMessage shouldBe "user"
    thrown should not be a[ColumnarFallback]
    hits.get() shouldBe 2
  }

  "a user IllegalArgumentException under mapPartitions" should "propagate and not rerun on rows" in {
    val hits = new AtomicInteger
    val filtered = DistCollection(Seq(1, 2, 3), 1).filter { value =>
      hits.incrementAndGet()
      if (value == 2) then throw new IllegalArgumentException("user")
      true
    }
    val thrown = intercept[IllegalArgumentException] {
      filtered.mapPartitions(rows => rows).collect()
    }
    thrown.getMessage shouldBe "user"
    thrown should not be a[ColumnarFallback]
    hits.get() shouldBe 2
  }

private final case class CP(_1: Int, _2: Int) extends Product2[Int, Int]
private final case class CPL(_1: Long, _2: Long) extends Product2[Long, Long]
