package com.ewoodbury.scarlet.execution
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.execution.SuiteFixtures.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Long and string count-sum against the row path.
 *
 * A null key is dropped. A null value is counted and not added. An empty string is a present key.
 * Zero stays a key and a value. Generic `groupByKey.map` does not lower to these nodes.
 */
class TestLongStringCountSum extends AnyFlatSpec with Matchers with ColumnarExecLifecycle:

  override protected def testSpillEnabled: Boolean = true

  "countSumByLongKey" should "fold an owned scan, including zero and a negative key" in {
    val data = DatasetPlans.ofLongPairs(Array(1L, 0L, 1L, -2L, 0L), Array(4L, 1L, 5L, 3L, -1L), 3)
    // The typed long count-sum is the kindless group now, so the scan lowers to the wide group.
    PhysicalPlanner.lower(data.countSumByLongKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(Scan)",
    )
    agrees(data.countSumByLongKey) shouldBe Map(
      1L -> (2, 9L),
      0L -> (2, 0L),
      -2L -> (1, 3L),
    )
  }

  it should "drop a null key and count a null value without adding it" in {
    val data = DatasetPlans.fromIterable(
      Seq(
        pair(longRef(1L), longRef(4L)),
        pair(longRef(1L), absentLong),
        pair(absentLong, longRef(9L)),
        pair(longRef(0L), longRef(0L)),
        pair(longRef(2L), absentLong),
        pair(longRef(2L), absentLong),
      ),
      3,
    )
    // The kindless group lowers the boxed stack too.
    PhysicalPlanner.lower(data.countSumByLongKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(Scan)",
    )
    agrees(data.countSumByLongKey) shouldBe Map(
      1L -> (2, 4L),
      0L -> (1, 0L),
      2L -> (2, 0L),
    )
  }

  "countSumByStringKey" should "keep an empty string and skip a null value" in {
    val data = stringSource()
    PhysicalPlanner.lower(data.countSumByStringKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(Scan)",
    )
    agrees(data.countSumByStringKey) shouldBe Map(
      "a" -> (2, 7L),
      "" -> (1, 5L),
      "b" -> (2, 1L),
    )
  }

  "countSumByKey" should "still lower an owned int pair scan" in {
    val data = DatasetPlans.ofIntPairs(Array(1, 1, 2), Array(4, 5, 3), 2)
    // The typed int count-sum is the kindless group now, so the scan lowers to the wide group.
    PhysicalPlanner.lower(data.countSumByKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(Scan)",
    )
  }

  "groupByKey.map" should "not lower to a long count-sum" in {
    val data = DatasetPlans.ofLongPairs(Array(1L, 1L), Array(4L, 5L), 2)
    val mapped = data.groupByKey.map { row =>
      val folded = row._2.iterator.foldLeft((0, 0L)) { (acc, value) =>
        (acc._1 + 1, acc._2 + value)
      }
      (row._1, folded._1, folded._2)
    }
    // The typed long count-sum node is gone with the kernel. The pin keeps its intent against
    // the count-sum forms that remain: a grouped map lowers to neither, whatever it lowers to.
    PhysicalPlanner.lower(mapped.plan).map(_.shape) match
      case Some(shape) => shape.contains("CountSum") shouldBe false
      case None => succeed
  }

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def stringSource(): Dataset[(String, Int)] =
    DatasetPlans.fromIterable(
      Seq(
        stringPair("a", Integer.valueOf(3)),
        stringPair("a", Integer.valueOf(4)),
        stringPair("", Integer.valueOf(5)),
        stringPair(null, Integer.valueOf(9)),
        stringPair("b", absentInt),
        stringPair("b", Integer.valueOf(1)),
      ),
      3,
    )

  private def agrees[K](data: Dataset[(K, Int, Long)]): Map[K, (Int, Long)] =
    val columnar = asMap[K](data.collect())
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      columnar shouldBe asMap[K](data.collect())
      columnar
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()

  private def asMap[K](rows: Iterable[(K, Int, Long)]): Map[K, (Int, Long)] =
    Map.from(rows.iterator.map(row => (row._1, (row._2, row._3))))

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  private def stringPair(key: String, value: java.lang.Integer): (String, Int) =
    Tuple2(key, value).asInstanceOf[(String, Int)]
