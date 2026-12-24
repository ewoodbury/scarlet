package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink, GroupByKey}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * The typed `countSumByIntLongKey` on `(Int, Long)` pairs — an int-pair scan widened by a
 * `Long => Long` value map — moves onto SQL's kindless group path the way 57 moved the int family
 * and 58 the long family. The call stores the group SQL writes for `count(*), sum(v)`: the key
 * column as the group key, the classic `Sum`/`Min`/`Max` bundle over the value column, and the
 * kind unset — so it lowers through the same operator the SQL grouped count and sum run, comes out
 * of [[Optimize.simplify]] unchanged like its SQL twin, and returns the SQL twin's rows. The null
 * contracts of the typed call hold on the new route: a null key is dropped, a null value is
 * counted and not added, a key whose values are all null emits a row with a zero sum, the count
 * narrows to `Int` with the two's-complement wrap, and the sum stays a `Long` at full 64-bit width
 * end to end. The widened stack runs the bridge's staged path — the fused pair fold refuses an
 * int-long map, so the staged path is the SQL route for it too.
 */
class TestIntLongCountSumKindlessParity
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

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    super.afterEach()

  private val rows = 400
  private val keys = Array.tabulate(rows)(row => row % 200)
  private val values = Array.tabulate(rows)(row => if (row % 7 == 0) then -row else row)

  /** The typed family: an owned int-pair scan widened to long values. */
  private def widened: Dataset[(Int, Long)] =
    DatasetPlans.ofIntPairs(keys, values, 4).mapValues((value: Int) => value.toLong)

  private def table: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", keys), WideInput.longs("v", values.map(_.toLong))),
      4,
    )

  "the typed int-long count-sum" should "store the group SQL writes for a grouped count and sum" in {
    relOf(widened.countSumByIntLongKey) shouldBe
      Rel.Aggregate(
        Rel.ElemScan(),
        Vector(0),
        Vector(Measure.Sum(1), Measure.Min(1), Measure.Max(1)),
        None,
      )
  }

  "the lowered group" should "be the operator the SQL grouped count and sum run" in {
    PhysicalPlanner.lower(widened.countSumByIntLongKey.plan).map(_.shape) shouldBe
      Some("WideGroup(IntLongMapValue(Scan))")
  }

  it should "reach Optimize like its SQL twin" in {
    passesOptimize(widened.countSumByIntLongKey)
    sqlPassesOptimize("select k, count(*), sum(v) from t group by k")
  }

  it should "return the SQL twin's rows and build no value lists" in {
    GroupByKey.resetValueListsBuilt()
    val sql = "select k, count(*), sum(v) from t group by k"
    intTripleRows(widened.countSumByIntLongKey.collect().toList) shouldBe sqlRows(sql)
    GroupByKey.valueListsBuilt shouldBe 0L
  }

  it should "keep the null contracts on the new route" in {
    val data = nullPairs()
    val expected = Map(1 -> (2, 9L), 2 -> (1, 0L), 5 -> (2, 4L), 7 -> (2, 4L))
    groupsOf(data.countSumByIntLongKey.collect()) shouldBe expected
    onRows(groupsOf(data.countSumByIntLongKey.collect())) shouldBe expected
    // A key whose values are all null still emits a row, so the count is the four published rows.
    data.countSumByIntLongKey.count() shouldBe 4L
    data.countSumByIntLongKey.take(2).size shouldBe 2
  }

  it should "keep the extreme keys, 64-bit sums past the Int range, and the empty input" in {
    val extremes = DatasetPlans
      .ofIntPairs(
        Array(Int.MinValue, 1, Int.MaxValue, -1),
        Array(4, 1, -5, Int.MaxValue),
        2,
      )
      .mapValues((value: Int) => value.toLong)
    groupsOf(extremes.countSumByIntLongKey.collect()) shouldBe
      Map(
        Int.MinValue -> (1, 4L),
        1 -> (1, 1L),
        Int.MaxValue -> (1, -5L),
        -1 -> (1, Int.MaxValue.toLong),
      )
    val wide = DatasetPlans
      .ofIntPairs(Array(1, 1), Array(Int.MaxValue, Int.MaxValue), 2)
      .mapValues((value: Int) => value.toLong)
    // The sum stays a `Long` past the `Int` range at full width; the count narrows with the
    // two's-complement wrap the contract documents.
    groupsOf(wide.countSumByIntLongKey.collect()) shouldBe
      Map(1 -> (2, (Int.MaxValue.toLong * 2L)))
    val empty = emptyPairs()
    groupsOf(empty.countSumByIntLongKey.collect()) shouldBe Map.empty[Int, (Int, Long)]
    empty.countSumByIntLongKey.count() shouldBe 0L
  }

  it should "match the row fold on the row path" in {
    val columnar = groupsOf(widened.countSumByIntLongKey.collect())
    columnar.size shouldBe keys.distinct.length
    onRows(groupsOf(widened.countSumByIntLongKey.collect())) shouldBe columnar
  }

  it should "lower the widening, a filter, and a long map" in {
    val base = DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 1)
    val widenedSource = base.mapValues((value: Int) => value.toLong)
    shapeOrNone(widenedSource.countSumByIntLongKey) shouldBe
      Some("WideGroup(IntLongMapValue(Scan))")
    shapeOrNone(
      widenedSource.filterValues((value: Long) => value > 0L).countSumByIntLongKey,
    ) shouldBe
      Some("WideGroup(FilterValue(IntLongMapValue(Scan)))")
    shapeOrNone(widenedSource.mapValues((value: Long) => value + 1L).countSumByIntLongKey) shouldBe
      Some("WideGroup(MapValue(IntLongMapValue(Scan)))")
  }

  it should "keep a whole-row filter on the interpreted path" in {
    val data = widened.filter((pair: (Int, Long)) => pair._1 % 3 != 0 && pair._2 >= 0L)
    PhysicalPlanner.lower(data.countSumByIntLongKey.plan).map(_.shape) shouldBe
      Some("WideGroup(FilterRow(IntLongMapValue(Scan)))")
    val columnar = ColumnMetrics.withSink(new CountingSink) {
      val found = data.countSumByIntLongKey.collect()
      ColumnMetrics.primitiveEncodeCount should be > 0L
      found
    }
    // The interpreted path folds the same rows the row path folds; the filter drops a row only
    // when its key is a multiple of three or its value is negative.
    groupsOf(columnar) shouldBe onRows(groupsOf(data.countSumByIntLongKey.collect()))
    groupsOf(columnar).size should be < groupsOf(widened.countSumByIntLongKey.collect()).size
    GroupByKey.valueListsBuilt shouldBe 0L
  }

  it should "match the row fold on the filtered int-long two-group fixture" in {
    val data = DatasetPlans
      .ofIntPairs(
        Array(0, 1, 2, 3, 4, 5, 1, 3, 6, 9),
        Array(4, -2, 5, 1, 0, 8, 3, 7, -4, 2),
        2,
      )
      .mapValues((value: Int) => value.toLong)
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Long) => value >= 0L)
    GroupByKey.resetValueListsBuilt()
    val triples = data.countSumByIntLongKey.collect().toList
    intTripleChecksum(triples) shouldBe 11672L
    groupsOf(triples) shouldBe Map(1 -> (1, 3L), 2 -> (1, 5L), 4 -> (1, 0L), 5 -> (1, 8L))
    GroupByKey.valueListsBuilt shouldBe 0L
    onRows(groupsOf(data.countSumByIntLongKey.collect())) shouldBe groupsOf(triples)
  }

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def nullPairs(): Dataset[(Int, Long)] =
    def cell(key: Any, value: Any): (Any, Any) = (key, value)
    val source = Plan.Source(
      Seq(
        Partition(
          Seq(cell(1, 4L), cell(null, 9L), cell(5, 1L), cell(1, 5L), cell(7, null)),
        ),
        Partition(Seq(cell(5, 3L), cell(2, null), cell(null, 8L), cell(7, 4L))),
      ),
    )
    DatasetPlans(source.asInstanceOf[Plan[(Int, Long)]])

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
  private def emptyPairs(): Dataset[(Int, Long)] =
    val source = Plan.Source(Seq(Partition(Seq.empty[Any]), Partition(Seq.empty[Any])))
    DatasetPlans(source.asInstanceOf[Plan[(Int, Long)]])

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

  private def intTripleRows(triples: List[(Int, Int, Long)]): List[(Long, Long, Long)] =
    triples.map { case (key, count, sum) => (key.toLong, count.toLong, sum) }.sorted

  private def intTripleChecksum(rows: Iterable[(Int, Int, Long)]): Long =
    rows.iterator.toSeq
      .sortBy { case (key, _, _) => key }
      .foldLeft(0L) { (total, row) =>
        val (key, count, sum) = row
        total + (key.toLong * 31L + count.toLong) * 31L + sum
      }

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
    finally EngineConfig.set(saved)

  private def shapeOrNone(collection: Dataset[?]): Option[String] =
    PhysicalPlanner.lower(collection.plan).map(_.shape)
