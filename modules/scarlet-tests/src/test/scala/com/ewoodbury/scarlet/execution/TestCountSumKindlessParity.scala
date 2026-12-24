package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.GroupByKey
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Parity pins for the typed `countSumByKey` move onto SQL's kindless group path.
 *
 * The typed count-sum stores the group SQL writes for `count(*), sum(v)` — the key column as the
 * group key, the classic `Sum`/`Min`/`Max` bundle over the value column, and the kind unset — so
 * it lowers through the same operator the SQL grouped count and sum run, comes out of
 * [[Optimize.simplify]] unchanged like its SQL twin, and returns the SQL twin's rows. The null
 * contracts of the typed call hold on the new route: a null key is dropped, a null value is
 * counted and not added, a key whose values are all null emits a row with a zero sum, the count
 * narrows to `Int` with the two's-complement wrap, and the sum stays a `Long`.
 */
class TestCountSumKindlessParity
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
    GroupByKey.resetValueListsBuilt()

  private val rows = 400
  private val keys = Array.tabulate(rows)(row => row % 200)
  private val values = Array.tabulate(rows)(row => if (row % 7 == 0) then -row else row)

  private def ints: Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(keys, values, 4)

  private def table: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", keys), WideInput.ints("v", values)),
      4,
    )

  "the typed countSumByKey" should "store the group SQL writes for a grouped count and sum" in {
    relOf(ints.countSumByKey) shouldBe
      Rel.Aggregate(
        Rel.ElemScan(),
        Vector(0),
        Vector(Measure.Sum(1), Measure.Min(1), Measure.Max(1)),
        None,
      )
  }

  "the lowered group" should "be the operator the SQL grouped count and sum run" in {
    PhysicalPlanner.lower(ints.countSumByKey.plan).map(_.shape) shouldBe Some("WideGroup(Scan)")
  }

  "the typed count-sum" should "reach Optimize like its SQL twin" in {
    passesOptimize(ints.countSumByKey)
    sqlPassesOptimize("select k, count(*), sum(v) from t group by k")
  }

  it should "return the SQL twin's rows and build no value lists" in {
    GroupByKey.resetValueListsBuilt()
    val sql = "select k, count(*), sum(v) from t group by k"
    tripleRows(ints.countSumByKey.collect().toList) shouldBe sqlRows(sql)
    GroupByKey.valueListsBuilt shouldBe 0L
  }

  it should "keep the null contracts on the new route" in {
    val data = nullPairs()
    val expected = Map(1 -> (2, 9L), 2 -> (1, 0L), 5 -> (2, 4L), 7 -> (2, 4L))
    groupsOf(data.countSumByKey.collect()) shouldBe expected
    onRows(groupsOf(data.countSumByKey.collect())) shouldBe expected
    // A key whose values are all null still emits a row, so the count is the four published rows.
    data.countSumByKey.count() shouldBe 4L
    data.countSumByKey.take(2).size shouldBe 2
  }

  it should "keep the extreme ints and the empty input" in {
    val extremes =
      DatasetPlans.ofIntPairs(Array(1, 1, 2, 2), Array(Int.MinValue, 1, Int.MaxValue, -1), 2)
    groupsOf(extremes.countSumByKey.collect()) shouldBe
      Map(1 -> (2, Int.MinValue.toLong + 1L), 2 -> (2, Int.MaxValue.toLong - 1L))
    val empty = emptyPairs()
    groupsOf(empty.countSumByKey.collect()) shouldBe Map.empty[Int, (Int, Long)]
    empty.countSumByKey.count() shouldBe 0L
  }

  it should "match the row fold on the row path" in {
    val columnar = groupsOf(ints.countSumByKey.collect())
    columnar.size shouldBe keys.distinct.length
    onRows(groupsOf(ints.countSumByKey.collect())) shouldBe columnar
  }

  it should "match the row fold on the filter-twogroup fixture" in {
    val data = CrossEngineShapes.twoGroup(twogroup())
    GroupByKey.resetValueListsBuilt()
    val triples = data.collect().toList
    CrossEngineShapes.tripleChecksum(triples) shouldBe 11672L
    groupsOf(triples) shouldBe expectedGroups
    GroupByKey.valueListsBuilt shouldBe 0L
  }

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def nullPairs(): Dataset[(Int, Int)] =
    def cell(key: Any, value: Any): (Any, Any) = (key, value)
    val source = Plan.Source(
      Seq(
        Partition(Seq(cell(1, 4), cell(null, 9), cell(5, 1), cell(1, 5), cell(7, null))),
        Partition(Seq(cell(5, 3), cell(2, null), cell(null, 8), cell(7, 4))),
      ),
    )
    DatasetPlans(source.asInstanceOf[Plan[(Int, Int)]])

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
  private def emptyPairs(): Dataset[(Int, Int)] =
    val source = Plan.Source(Seq(Partition(Seq.empty[Any]), Partition(Seq.empty[Any])))
    DatasetPlans(source.asInstanceOf[Plan[(Int, Int)]])

  private def twogroup(): Dataset[(Int, Int)] =
    DatasetPlans
      .ofIntPairs(
        Array(0, 1, 2, 3, 4, 5, 1, 3, 6, 9),
        Array(4, -2, 5, 1, 0, 8, 3, 7, -4, 2),
        2,
      )
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)

  private val expectedGroups = Map(1 -> (1, 3L), 2 -> (1, 5L), 4 -> (1, 0L), 5 -> (1, 8L))

  private def groupsOf(triples: Iterable[(Int, Int, Long)]): Map[Int, (Int, Long)] =
    triples.map { case (key, count, sum) => key -> (count, sum) }.toMap

  private def relOf(collection: Dataset[?]): Rel =
    collection.plan match
      case Plan.RelOp(rel, _) => rel
      case other => fail(s"expected a relational plan, got $other")

  /** The typed plan comes out of [[Optimize.simplify]] unchanged, like its SQL twin. */
  private def passesOptimize(typed: Dataset[?]): Unit =
    val typedRel = relOf(typed)
    Optimize.simplify(typedRel) shouldBe typedRel

  private def sqlPassesOptimize(sql: String): Unit =
    val sqlRel = relOf(sqlPlan(sql))
    Optimize.simplify(sqlRel) shouldBe sqlRel

  private def sqlPlan(sql: String) =
    Sql.run(sql, Map("t" -> table)) match
      case QueryResult.Rows(result) => result
      case other => fail(s"expected rows for $sql, got $other")

  private def sqlRows(sql: String): List[(Long, Long, Long)] =
    sqlPlan(sql)
      .collect()
      .toList
      .map(row => (longOf(row, 0), longOf(row, 1), longOf(row, 2)))
      .sorted

  private def tripleRows(triples: List[(Int, Int, Long)]): List[(Long, Long, Long)] =
    triples.map { case (key, count, sum) => (key.toLong, count.toLong, sum) }.sorted

  private def longOf(row: Row, ordinal: Int): Long =
    row.cells.lift(ordinal) match
      case Some(Cell.Int32(value)) => value.toLong
      case Some(Cell.Int64(value)) => value
      case other => fail(s"expected a numeric cell at $ordinal, got $other")

  private def onRows[A](body: => A): A =
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()
