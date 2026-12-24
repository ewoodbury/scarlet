package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * The assignment-60 rework partially aggregates each input batch before the shuffle and merges the
 * partial counts and sums by key. This suite pins the behavior the rework must not change at a
 * scale where one key spans many input batches and therefore many partials: 1,024 distinct keys
 * with 16 rows each, a null value on every 11th row, one key whose values are all null, the
 * empty-string key, and one null-key row. The expected groups are computed from the same rows, so
 * the suite is a result pin on either route.
 */
class TestStringCountSumManyKeys
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycle:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8,
        threadPoolSize = 2,
        defaultPartitions = 4,
        spillEnabled = false,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    super.afterEach()

  private val keyCount = 1024
  private val perKey = 16

  /** Deterministic boxed rows: a null value every 11th row, negatives every 7th. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def cells: Vector[(String, Integer)] =
    val main = 0 until keyCount * perKey
    val values = main.iterator.map { row =>
      val value: Integer =
        if row % 11 == 0 then null
        else if row % 7 == 0 then Integer.valueOf(-row)
        else Integer.valueOf(row)
      (s"k${row % keyCount}", value)
    }
    val allNull = (0 until perKey).map(_ => ("an", null))
    val emptyKey = (0 until perKey).map { row =>
      ("", Integer.valueOf(if (row % 3 == 0) then -row else row))
    }
    values.toVector ++ allNull ++ emptyKey :+ ((null, Integer.valueOf(99)): (String, Integer))

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def expected: Map[String, (Int, Long)] =
    cells
      .filter(_._1 != null)
      .groupBy(_._1)
      .map { case (key, rows) =>
        val sum = rows.iterator.map(_._2).filter(_ != null).map(_.longValue()).sum
        key -> (rows.size -> sum)
      }

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def pairs: Dataset[(String, Int)] =
    def cell(row: (String, Integer)): (Any, Any) = (row._1, row._2)
    val all = cells
    val quarter = all.length / 4
    val partitions = Seq(
      all.take(quarter),
      all.slice(quarter, quarter * 2),
      all.slice(quarter * 2, quarter * 3),
      all.drop(quarter * 3),
    ).map(rows => Partition(rows.map(cell)))
    val source = Plan.Source(partitions)
    DatasetPlans(source.asInstanceOf[Plan[(String, Int)]])

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
  private def emptyPairs: Dataset[(String, Int)] =
    val source = Plan.Source(Seq(Partition(Seq.empty[Any]), Partition(Seq.empty[Any])))
    DatasetPlans(source.asInstanceOf[Plan[(String, Int)]])

  private def groupsOf(triples: Iterable[(String, Int, Long)]): Map[String, (Int, Long)] =
    triples.map { case (key, count, sum) => key -> (count, sum) }.toMap

  private def onRows[A](body: => A): A =
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally EngineConfig.set(saved)

  "the string count-sum at 1,024-key scale" should "merge every partial of a key into one group" in {
    val want = expected
    want.size shouldBe keyCount + 2
    groupsOf(pairs.countSumByStringKey.collect()) shouldBe want
    pairs.countSumByStringKey.count() shouldBe (keyCount + 2).toLong
  }

  it should "agree with the row path at scale" in {
    val columnar = groupsOf(pairs.countSumByStringKey.collect())
    onRows(groupsOf(pairs.countSumByStringKey.collect())) shouldBe columnar
  }

  it should "keep the null contracts at scale" in {
    val groups = groupsOf(pairs.countSumByStringKey.collect())
    // The all-null key emits one group: every row counts, and the sum of no values is the zero
    // the contract documents.
    groups("an") shouldBe (perKey -> 0L)
    // The empty string is a present key.
    groups("")._1 shouldBe perKey
    // A null value is counted and not added: a key's sum is its present values only.
    val mixed = groups(s"k${7 % keyCount}")
    mixed._1 shouldBe perKey
    // The null-key row drops; no group is missing and none is extra.
    groups.size shouldBe keyCount + 2
  }

  it should "publish empty batches on an empty input" in {
    groupsOf(emptyPairs.countSumByStringKey.collect()) shouldBe Map.empty[String, (Int, Long)]
    emptyPairs.countSumByStringKey.count() shouldBe 0L
    emptyPairs.countSumByStringKey.take(2).size shouldBe 0
  }
