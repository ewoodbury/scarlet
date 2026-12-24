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
 * The typed `countSumByStringKey` on `(String, Int)` pairs moves onto SQL's kindless group path
 * the way 57 moved the int family, 58 the long family, and 59 the int-long family. The call stores
 * the group SQL writes for `count(*), sum(v)`: the key column as the group key, the classic
 * `Sum`/`Min`/`Max` bundle over the value column, and the kind unset — so it lowers through the
 * same operator the SQL grouped count and sum run, comes out of [[Optimize.simplify]] unchanged
 * like its SQL twin, and returns the SQL twin's rows. The null contracts of the typed call hold on
 * the new route: a null key is dropped, an empty string is a present key, a null value is counted
 * and not added, a key whose values are all null emits a row with a zero sum, the count narrows to
 * `Int` with the two's-complement wrap, and the sum stays a `Long` at full 64-bit width. The
 * string stack runs the bridge's staged path — the fused pair fold is int and long only, so the
 * staged path is the SQL route for it too.
 */
class TestStringCountSumKindlessParity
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
  private val keyArr = Array.tabulate(rows)(row => s"k${row % 200}")
  private val valueArr = Array.tabulate(rows)(row => if (row % 7 == 0) then -row else row)

  /** The typed family: boxed `(String, Int)` rows, the shape the API stores them in. */
  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
  private def pairs: Dataset[(String, Int)] =
    def cell(row: Int): (Any, Any) = (keyArr(row), Integer.valueOf(valueArr(row)))
    val cells = 0 until rows
    val half = rows / 2
    val source = Plan.Source(
      Seq(Partition(cells.take(half).map(cell)), Partition(cells.drop(half).map(cell))),
    )
    DatasetPlans(source.asInstanceOf[Plan[(String, Int)]])

  private def table: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.strings("k", keyArr), WideInput.ints("v", valueArr)),
      4,
    )

  "the typed string count-sum" should "store the group SQL writes for a grouped count and sum" in {
    relOf(pairs.countSumByStringKey) shouldBe
      Rel.Aggregate(
        Rel.ElemScan(),
        Vector(0),
        Vector(Measure.Sum(1), Measure.Min(1), Measure.Max(1)),
        None,
      )
  }

  "the lowered group" should "be the operator the SQL grouped count and sum run" in {
    PhysicalPlanner.lower(pairs.countSumByStringKey.plan).map(_.shape) shouldBe
      Some("WideGroup(Scan)")
  }

  it should "reach Optimize like its SQL twin" in {
    passesOptimize(pairs.countSumByStringKey)
    sqlPassesOptimize("select k, count(*), sum(v) from t group by k")
  }

  it should "return the SQL twin's rows and build no value lists" in {
    GroupByKey.resetValueListsBuilt()
    val sql = "select k, count(*), sum(v) from t group by k"
    stringTripleRows(pairs.countSumByStringKey.collect().toList) shouldBe sqlRows(sql)
    GroupByKey.valueListsBuilt shouldBe 0L
  }

  it should "keep the null contracts on the new route" in {
    val data = nullPairs()
    val expected = Map("a" -> (2, 7), "" -> (1, 5), "b" -> (2, 1))
    groupsOf(data.countSumByStringKey.collect()) shouldBe expected
    onRows(groupsOf(data.countSumByStringKey.collect())) shouldBe expected
    // A key whose values are all null still emits a row, so the count is the three published rows.
    data.countSumByStringKey.count() shouldBe 3L
    data.countSumByStringKey.take(2).size shouldBe 2
  }

  it should "keep the extreme keys, 64-bit sums past the Int range, and the empty input" in {
    val extremes = boxedPairs(
      Seq(("", Integer.valueOf(4)), ("é", Integer.valueOf(-5)), ("e\u0301", Integer.valueOf(1))),
    )
    groupsOf(extremes.countSumByStringKey.collect()) shouldBe
      Map("" -> (1, 4), "é" -> (1, -5L), "e\u0301" -> (1, 1L))
    val wide = boxedPairs(
      Seq(
        ("a", Integer.valueOf(Int.MaxValue)),
        ("a", Integer.valueOf(Int.MaxValue)),
        ("a", Integer.valueOf(Int.MinValue)),
      ),
    )
    // The sum stays a `Long` past the `Int` range at full width; the count narrows with the
    // two's-complement wrap the contract documents.
    groupsOf(wide.countSumByStringKey.collect()) shouldBe
      Map("a" -> (3, (Int.MaxValue.toLong * 2L + Int.MinValue.toLong)))
    val empty = emptyPairs()
    groupsOf(empty.countSumByStringKey.collect()) shouldBe Map.empty[String, (Int, Long)]
    empty.countSumByStringKey.count() shouldBe 0L
  }

  it should "match the row fold on the row path" in {
    val columnar = groupsOf(pairs.countSumByStringKey.collect())
    columnar.size shouldBe keyArr.distinct.length
    onRows(groupsOf(pairs.countSumByStringKey.collect())) shouldBe columnar
  }

  it should "lower a value map and a value filter" in {
    val base = boxedPairs(Seq(("a", Integer.valueOf(1)), ("b", Integer.valueOf(2))))
    shapeOrNone(base.countSumByStringKey) shouldBe Some("WideGroup(Scan)")
    shapeOrNone(base.mapValues((value: Int) => value + 1).countSumByStringKey) shouldBe
      Some("WideGroup(MapValue(Scan))")
    shapeOrNone(base.filterValues((value: Int) => value > 0).countSumByStringKey) shouldBe
      Some("WideGroup(FilterValue(Scan))")
  }

  it should "keep a whole-row filter on the interpreted path" in {
    val data = pairs.filter((pair: (String, Int)) => pair._1 != "k3" && pair._2 >= 0)
    PhysicalPlanner.lower(data.countSumByStringKey.plan).map(_.shape) shouldBe
      Some("WideGroup(FilterRow(Scan))")
    val columnar = data.countSumByStringKey.collect()
    // The interpreted path folds the same rows the row path folds; the filter drops a row only
    // when its key is "k3" or its value is negative. The string-pair encode counts no primitive
    // encode (unlike the int pair path), so the route shows in the shape and the zero value
    // lists, not in ColumnMetrics.
    groupsOf(columnar) shouldBe onRows(groupsOf(data.countSumByStringKey.collect()))
    groupsOf(columnar).size should be < groupsOf(pairs.countSumByStringKey.collect()).size
    GroupByKey.valueListsBuilt shouldBe 0L
  }

  it should "match the row fold on the filtered string two-group fixture" in {
    val data = boxedPairs(
      Seq(
        ("a", Integer.valueOf(4)),
        ("b", Integer.valueOf(-2)),
        ("c", Integer.valueOf(5)),
        ("d", Integer.valueOf(1)),
        ("a", Integer.valueOf(0)),
        ("b", Integer.valueOf(8)),
        ("c", Integer.valueOf(-4)),
        ("d", Integer.valueOf(2)),
      ),
    )
      .filterKeys((key: String) => key != "a")
      .filterValues((value: Int) => value >= 0)
    GroupByKey.resetValueListsBuilt()
    val triples = data.countSumByStringKey.collect().toList
    stringTripleChecksum(triples) shouldBe 285557L
    groupsOf(triples) shouldBe Map("b" -> (1, 8), "c" -> (1, 5), "d" -> (2, 3))
    GroupByKey.valueListsBuilt shouldBe 0L
    onRows(groupsOf(data.countSumByStringKey.collect())) shouldBe groupsOf(triples)
  }

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullPairs(): Dataset[(String, Int)] =
    boxedPairs(
      Seq(
        ("a", Integer.valueOf(3)),
        ("a", Integer.valueOf(4)),
        ("", Integer.valueOf(5)),
        (null, Integer.valueOf(9)),
        ("b", null),
        ("b", Integer.valueOf(1)),
      ),
    )

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def boxedPairs(cells: Seq[(String, Integer)]): Dataset[(String, Int)] =
    def cell(key: String, value: Integer): (Any, Any) = (key, value)
    val source = Plan.Source(
      Seq(
        Partition(cells.take(4).map { case (key, value) => cell(key, value) }),
        Partition(cells.drop(4).map { case (key, value) => cell(key, value) }),
      ),
    )
    DatasetPlans(source.asInstanceOf[Plan[(String, Int)]])

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
  private def emptyPairs(): Dataset[(String, Int)] =
    val source = Plan.Source(Seq(Partition(Seq.empty[Any]), Partition(Seq.empty[Any])))
    DatasetPlans(source.asInstanceOf[Plan[(String, Int)]])

  private def groupsOf(triples: Iterable[(String, Int, Long)]): Map[String, (Int, Long)] =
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

  private def sqlRows(sql: String): List[(String, Long, Long)] =
    sqlPlan(sql)
      .collect()
      .toList
      .map(row => (utf8Of(row, 0), longOf(row, 1), longOf(row, 2)))
      .sorted

  private def stringTripleRows(triples: List[(String, Int, Long)]): List[(String, Long, Long)] =
    triples.map { (key, count, sum) => (key, count.toLong, sum) }.sorted

  private def stringTripleChecksum(rows: Iterable[(String, Int, Long)]): Long =
    rows.iterator.toSeq
      .sortBy { case (key, _, _) => key }
      .foldLeft(0L) { (total, row) =>
        val (key, count, sum) = row
        total + (key.hashCode.toLong * 31L + count.toLong) * 31L + sum
      }

  private def utf8Of(row: Row, ordinal: Int): String =
    row.cells.lift(ordinal) match
      case Some(Cell.Utf8(value)) => value
      case other => fail(s"expected a string cell at $ordinal, got $other")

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
