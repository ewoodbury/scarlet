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
 * Parity pins for the typed `minByKey` and `maxByKey` move onto SQL's kindless group path.
 *
 * The typed extrema store the group SQL writes for a grouped min or max — the key column as the
 * group key, one [[Measure.Min]] or [[Measure.Max]] over the value column, and the kind unset — so
 * they lower through the same operator the SQL grouped min or max runs, come out of
 * [[Optimize.simplify]] unchanged like their SQL twins, and return the SQL twin's rows. The null
 * contracts of the typed calls hold on the new route: a null key is dropped, a null value is
 * skipped, and a key whose values are all null emits no row.
 */
class TestExtremumKindlessParity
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

  "the typed minByKey" should "store the group SQL writes for a grouped min" in {
    relOf(ints.minByKey) shouldBe
      Rel.Aggregate(Rel.ElemScan(), Vector(0), Vector(Measure.Min(1)), None)
  }

  "the typed maxByKey" should "store the group SQL writes for a grouped max" in {
    relOf(ints.maxByKey) shouldBe
      Rel.Aggregate(Rel.ElemScan(), Vector(0), Vector(Measure.Max(1)), None)
  }

  "the lowered group" should "be the operator the SQL grouped min or max runs" in {
    PhysicalPlanner.lower(ints.minByKey.plan).map(_.shape) shouldBe Some("WideGroupList(Scan)")
    PhysicalPlanner.lower(ints.maxByKey.plan).map(_.shape) shouldBe Some("WideGroupList(Scan)")
  }

  "the typed extrema" should "reach Optimize like their SQL twins" in {
    passesOptimize(ints.minByKey)
    passesOptimize(ints.maxByKey)
    sqlPassesOptimize("select k, min(v) from t group by k")
    sqlPassesOptimize("select k, max(v) from t group by k")
  }

  it should "return the SQL twin's rows and build no value lists" in {
    GroupByKey.resetValueListsBuilt()
    val minSql = "select k, min(v) from t group by k"
    val maxSql = "select k, max(v) from t group by k"
    pairRows(ints.minByKey.collect().toList) shouldBe sqlRows(minSql)
    pairRows(ints.maxByKey.collect().toList) shouldBe sqlRows(maxSql)
    GroupByKey.valueListsBuilt shouldBe 0L
  }

  it should "keep the null contracts on the new route" in {
    val data = nullPairs()
    data.minByKey.collect().toMap shouldBe Map(1 -> 4, 5 -> 1)
    data.maxByKey.collect().toMap shouldBe Map(1 -> 5, 5 -> 3)
    onRows(data.minByKey.collect().toMap) shouldBe Map(1 -> 4, 5 -> 1)
    onRows(data.maxByKey.collect().toMap) shouldBe Map(1 -> 5, 5 -> 3)
    // The all-null keys 7 and 2 emit no row, so the count is the two published rows.
    data.minByKey.count() shouldBe 2L
    data.maxByKey.count() shouldBe 2L
    data.minByKey.take(2).size shouldBe 2
  }

  it should "keep the extreme int and the empty input" in {
    val extremes =
      DatasetPlans.ofIntPairs(Array(1, 1, 2, 2), Array(Int.MinValue, 1, Int.MaxValue, -1), 2)
    extremes.minByKey.collect().toMap shouldBe Map(1 -> Int.MinValue, 2 -> -1)
    extremes.maxByKey.collect().toMap shouldBe Map(1 -> 1, 2 -> Int.MaxValue)
    val empty = emptyPairs()
    empty.minByKey.collect().toMap shouldBe Map.empty[Int, Int]
    empty.maxByKey.collect().toMap shouldBe Map.empty[Int, Int]
    empty.minByKey.count() shouldBe 0L
    empty.maxByKey.count() shouldBe 0L
  }

  it should "match the row fold on the row path" in {
    val columnarMin = ints.minByKey.collect().toMap
    val columnarMax = ints.maxByKey.collect().toMap
    columnarMin.size shouldBe keys.distinct.length
    onRows(ints.minByKey.collect().toMap) shouldBe columnarMin
    onRows(ints.maxByKey.collect().toMap) shouldBe columnarMax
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
        Partition(Seq(cell(5, 3), cell(2, null), cell(null, 8), cell(7, null))),
      ),
    )
    DatasetPlans(source.asInstanceOf[Plan[(Int, Int)]])

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
  private def emptyPairs(): Dataset[(Int, Int)] =
    val source = Plan.Source(Seq(Partition(Seq.empty[Any]), Partition(Seq.empty[Any])))
    DatasetPlans(source.asInstanceOf[Plan[(Int, Int)]])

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

  private def sqlRows(sql: String): List[(Long, Long)] =
    sqlPlan(sql)
      .collect()
      .toList
      .map(row => (longOf(row, 0), longOf(row, 1)))
      .sorted

  private def pairRows(pairs: List[(Int, Int)]): List[(Long, Long)] =
    pairs.map((key, value) => (key.toLong, value.toLong)).sorted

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
