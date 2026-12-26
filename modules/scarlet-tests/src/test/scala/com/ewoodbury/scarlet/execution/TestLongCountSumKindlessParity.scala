package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink, GroupByKey}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Parity pins for the typed `countSumByLongKey` move onto SQL's kindless group path.
 *
 * The typed long count-sum stores the group SQL writes for `count(*), sum(v)` — the key column as
 * the group key, the classic `Sum`/`Min`/`Max` bundle over the value column, and the kind unset —
 * so it lowers through the same operator the SQL grouped count and sum run, comes out of
 * [[Optimize.simplify]] unchanged like its SQL twin, and returns the SQL twin's rows. The null
 * contracts of the typed call hold on the new route: a null key is dropped, a null value is
 * counted and not added, a key whose values are all null emits a row with a zero sum, the count
 * narrows to `Int` with the two's-complement wrap, and the sum stays a `Long`. The fused fold
 * wraps an owned scan zero-copy.
 */
class TestLongCountSumKindlessParity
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
  private val keys = Array.tabulate(rows)(row => (row % 200).toLong)
  private val values =
    Array.tabulate(rows)(row => if (row % 7 == 0) then -row.toLong else row.toLong)

  private def longs: Dataset[(Long, Long)] =
    DatasetPlans.ofLongPairs(keys, values, 4)

  private def table: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.longs("k", keys), WideInput.longs("v", values)),
      4,
    )

  "the typed countSumByLongKey" should "store the group SQL writes for a grouped count and sum" in {
    relOf(longs.countSumByLongKey) shouldBe
      Rel.Aggregate(
        Rel.ElemScan(),
        Vector(0),
        Vector(Measure.Sum(1), Measure.Min(1), Measure.Max(1)),
        None,
      )
  }

  "the lowered group" should "be the operator the SQL grouped count and sum run" in {
    PhysicalPlanner.lower(longs.countSumByLongKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(Scan)",
    )
  }

  "the typed long count-sum" should "reach Optimize like its SQL twin" in {
    passesOptimize(longs.countSumByLongKey)
    sqlPassesOptimize("select k, count(*), sum(v) from t group by k")
  }

  it should "return the SQL twin's rows and build no value lists" in {
    GroupByKey.resetValueListsBuilt()
    val sql = "select k, count(*), sum(v) from t group by k"
    longTripleRows(longs.countSumByLongKey.collect().toList) shouldBe sqlRows(sql)
    GroupByKey.valueListsBuilt shouldBe 0L
  }

  it should "keep the null contracts on the new route" in {
    val data = nullPairs()
    val expected = Map(1L -> (2, 9L), 2L -> (1, 0L), 5L -> (2, 4L), 7L -> (2, 4L))
    groupsOf(data.countSumByLongKey.collect()) shouldBe expected
    onRows(groupsOf(data.countSumByLongKey.collect())) shouldBe expected
    // A key whose values are all null still emits a row, so the count is the four published rows.
    data.countSumByLongKey.count() shouldBe 4L
    data.countSumByLongKey.take(2).size shouldBe 2
  }

  it should "keep the extreme longs and the empty input" in {
    val extremes = DatasetPlans.ofLongPairs(
      Array(Long.MinValue, 1L, Long.MaxValue, -1L),
      Array(4L, 1L, -5L, Long.MaxValue),
      2,
    )
    groupsOf(extremes.countSumByLongKey.collect()) shouldBe
      Map(
        Long.MinValue -> (1, 4L),
        1L -> (1, 1L),
        Long.MaxValue -> (1, -5L),
        -1L -> (1, Long.MaxValue),
      )
    val wide = DatasetPlans.ofLongPairs(Array(1L, 1L), Array(1L << 40, 1L << 41), 2)
    // The sum stays a `Long` past the `Int` range; the count narrows with the two's-complement
    // wrap the contract documents.
    groupsOf(wide.countSumByLongKey.collect()) shouldBe Map(1L -> (2, (1L << 40) + (1L << 41)))
    val empty = emptyPairs()
    groupsOf(empty.countSumByLongKey.collect()) shouldBe Map.empty[Long, (Int, Long)]
    empty.countSumByLongKey.count() shouldBe 0L
  }

  it should "match the row fold on the row path" in {
    val columnar = groupsOf(longs.countSumByLongKey.collect())
    columnar.size shouldBe keys.distinct.length
    onRows(groupsOf(longs.countSumByLongKey.collect())) shouldBe columnar
  }

  it should "fold a dense owned scan past the fused threshold without encoding" in {
    // The fused fold wraps an owned scan in place only at or above its threshold; a
    // sub-threshold scan interprets and encodes instead. The pattern is repeated past the
    // threshold so the fold, not the interpreter, runs, and the wrap copies nothing.
    val reps = 11000
    val patternKey = Array(1L, 2L, 1L)
    val patternValue = Array(4L, -3L, 5L)
    val denseKeys = Array.tabulate(reps * 3)(row => patternKey(row % 3))
    val denseValues = Array.tabulate(reps * 3)(row => patternValue(row % 3))
    val dense = DatasetPlans.ofLongPairs(denseKeys, denseValues, 4)
    PhysicalPlanner.lower(dense.countSumByLongKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(Scan)",
    )
    owned(dense.countSumByLongKey) shouldBe
      Map(1L -> (2 * reps, 9L * reps), 2L -> (reps, -3L * reps))
    val keyed = dense.filterKeys((key: Long) => key % 2 != 0)
    PhysicalPlanner.lower(keyed.countSumByLongKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(FilterKey(Scan))",
    )
    owned(keyed.countSumByLongKey) shouldBe Map(1L -> (2 * reps, 9L * reps))
    val valued = dense.filterValues((value: Long) => value >= 0)
    PhysicalPlanner.lower(valued.countSumByLongKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(FilterValue(Scan))",
    )
    owned(valued.countSumByLongKey) shouldBe Map(1L -> (2 * reps, 9L * reps))
  }

  it should "cross an empty owned partition" in {
    // Sized past the fused threshold so the fold runs in place across the empty partition.
    val reps = 11000
    import com.ewoodbury.scarlet.core.internal.LongPairArrays
    val parts = Seq(
      Partition(
        LongPairArrays.fromOwned(
          Array.fill(reps * 2)(1L),
          Array.tabulate(reps * 2)(row => if (row % 2 == 0) then 4L else 5L),
        ),
      ),
      Partition(LongPairArrays.fromOwned(Array.empty[Long], Array.empty[Long])),
      Partition(LongPairArrays.fromOwned(Array.fill(reps)(2L), Array.fill(reps)(7L))),
    )
    val data = DatasetPlans(Plan.Source(parts, Plan.SourceDescriptor.LongPairs))
    PhysicalPlanner.lower(data.countSumByLongKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(Scan)",
    )
    owned(data.countSumByLongKey) shouldBe
      Map(1L -> (2 * reps, 9L * reps), 2L -> (reps, 7L * reps))
  }

  it should "keep a whole-row filter on the interpreted path" in {
    val data = DatasetPlans
      .ofLongPairs(keys, values, 4)
      .filter((pair: (Long, Long)) => pair._1 % 3 != 0 && pair._2 >= 0)
    PhysicalPlanner.lower(data.countSumByLongKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(FilterRow(Scan))",
    )
    val columnar = ColumnMetrics.withSink(new CountingSink) {
      val found = data.countSumByLongKey.collect()
      ColumnMetrics.primitiveEncodeCount should be > 0L
      found
    }
    // The interpreted path folds the same rows the row path folds; the filter drops a row only
    // when its key is a multiple of three or its value is negative.
    groupsOf(columnar) shouldBe onRows(groupsOf(data.countSumByLongKey.collect()))
    groupsOf(columnar).size should be < groupsOf(longs.countSumByLongKey.collect()).size
    GroupByKey.valueListsBuilt shouldBe 0L
  }

  it should "match the row fold on the filtered long two-group fixture" in {
    val data = DatasetPlans
      .ofLongPairs(
        Array(0L, 1L, 2L, 3L, 4L, 5L, 1L, 3L, 6L, 9L),
        Array(4L, -2L, 5L, 1L, 0L, 8L, 3L, 7L, -4L, 2L),
        2,
      )
      .filterKeys((key: Long) => key % 3 != 0)
      .filterValues((value: Long) => value >= 0)
    GroupByKey.resetValueListsBuilt()
    val triples = data.countSumByLongKey.collect().toList
    longTripleChecksum(triples) shouldBe 11672L
    groupsOf(triples) shouldBe Map(1L -> (1, 3L), 2L -> (1, 5L), 4L -> (1, 0L), 5L -> (1, 8L))
    GroupByKey.valueListsBuilt shouldBe 0L
    onRows(groupsOf(data.countSumByLongKey.collect())) shouldBe groupsOf(triples)
  }

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def nullPairs(): Dataset[(Long, Long)] =
    def cell(key: Any, value: Any): (Any, Any) = (key, value)
    val source = Plan.Source(
      Seq(
        Partition(
          Seq(cell(1L, 4L), cell(null, 9L), cell(5L, 1L), cell(1L, 5L), cell(7L, null)),
        ),
        Partition(Seq(cell(5L, 3L), cell(2L, null), cell(null, 8L), cell(7L, 4L))),
      ),
    )
    DatasetPlans(source.asInstanceOf[Plan[(Long, Long)]])

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
  private def emptyPairs(): Dataset[(Long, Long)] =
    val source = Plan.Source(Seq(Partition(Seq.empty[Any]), Partition(Seq.empty[Any])))
    DatasetPlans(source.asInstanceOf[Plan[(Long, Long)]])

  private def groupsOf(triples: Iterable[(Long, Int, Long)]): Map[Long, (Int, Long)] =
    triples.map { case (key, count, sum) => key -> (count, sum) }.toMap

  private def owned(counted: Dataset[(Long, Int, Long)]): Map[Long, (Int, Long)] =
    val found = ColumnMetrics.withSink(new CountingSink) {
      val collected = counted.collect()
      ColumnMetrics.primitiveEncodeCount shouldBe 0L
      collected
    }
    val columnar = groupsOf(found)
    columnar shouldBe onRows(groupsOf(counted.collect()))
    columnar

  private def relOf(collection: Dataset[?]): Rel =
    collection.plan match
      case Plan.RelOp(rel, _, _) => rel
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

  private def longTripleRows(triples: List[(Long, Int, Long)]): List[(Long, Long, Long)] =
    triples.map { case (key, count, sum) => (key, count.toLong, sum) }.sorted

  private def longTripleChecksum(rows: Iterable[(Long, Int, Long)]): Long =
    rows.iterator.toSeq
      .sortBy { case (key, _, _) => key }
      .foldLeft(0L) { (total, row) =>
        val (key, count, sum) = row
        total + (key * 31L + count.toLong) * 31L + sum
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
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()
