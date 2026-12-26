package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnPick, EngineConfig, Plan, Rel, WideInput}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Route pins for a typed value count over int pair columns: the count runs on the kernel the
 * equivalent SQL count uses. The typed plan stores each filter as a named pair column — the
 * [[Rel.FilterOpaque]] slot filter that lowers to a [[PhysicalOp.Filter]] naming the key or value
 * column of the pair scan — and the count runs [[NarrowPipeline.countKept]]: the same chunked
 * kernels [[NarrowPipeline.count]] runs over the pair batch, with the typed keeps as narrow
 * kernels and the last one tallying the survivors. The two shapes are the `EngineParityBench`
 * value-count and filter-count shapes. A whole-row filter is an arbitrary function the planner
 * cannot name as a column predicate; it counts on the same pass through
 * [[NarrowPipeline.foldKept]] with a tallying sink, and its results are pinned by the result
 * tests.
 */
class TestValueCountRoute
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
      ),
    )
    ScarletRuntime.get.shuffle.clear()
    NarrowPipeline.resetCountKeptCallsForTest()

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

  "typed value count" should "store each filter as a named pair column" in {
    ints.filterValues((value: Int) => value >= 0).plan match
      case Plan.RelOp(
            Rel.FilterOpaque(Rel.ElemScan(_), _, Some(ColumnPick.Value)),
            Vector(_),
            _,
          ) =>
        ()
      case other => fail(s"expected a value-slot filter over an element scan, got $other")
    ints
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .plan match
      case Plan.RelOp(
            Rel.FilterOpaque(Rel.ElemScan(_), _, Some(ColumnPick.Value)),
            Vector(
              Plan.RelOp(Rel.FilterOpaque(Rel.ElemScan(_), _, Some(ColumnPick.Key)), Vector(_), _),
            ),
            _,
          ) =>
        ()
      case other => fail(s"expected key-then-value slot filters, got $other")
  }

  it should "lower the value-count filter to a named column of the pair scan" in {
    namedSlots(ints.filterValues((value: Int) => value >= 0)) shouldBe
      Some(Set(PhysicalOp.Slot.Value))
  }

  it should "lower the filter-count filters to named columns of the pair scan" in {
    namedSlots(
      ints.filterKeys((key: Int) => key % 3 != 0).filterValues((value: Int) => value >= 0),
    ) shouldBe Some(Set(PhysicalOp.Slot.Key, PhysicalOp.Slot.Value))
  }

  it should "count on the SQL count kernel for value-count" in {
    route(
      ints.filterValues((value: Int) => value >= 0),
      "select k from t where v >= 0",
    )
  }

  it should "count on the SQL count kernel for filter-count" in {
    route(
      ints.filterKeys((key: Int) => key % 3 != 0).filterValues((value: Int) => value >= 0),
      "select k from t where k - k / 3 * 3 <> 0 and v >= 0",
    )
  }

  /**
   * The typed count lowers to a pair filter stack naming its columns, runs the narrow count
   * kernel, and equals the SQL count over the same rows.
   */
  private def route(
      filtered: Dataset[(Int, Int)],
      sql: String,
  ): Unit =
    val query = QueryContext.compatibility
    val typedOp = PhysicalPlanner
      .lower(filtered.plan, query)
      .getOrElse(fail("typed count did not lower"))
    // The tree that runs is a pair filter stack naming its columns over the pair scan.
    filterSlots(typedOp).isDefined shouldBe true
    NarrowPipeline.resetCountKeptCallsForTest()
    val typed = filtered.count()
    // The count entered the SQL count kernel's kept-keeps entry.
    NarrowPipeline.countKeptCallsForTest should be > 0
    val sqlOp = PhysicalPlanner
      .lower(sqlPlan(sql).plan, query)
      .getOrElse(fail(s"SQL count did not lower: $sql"))
    val sqlCount = QueryContext.run(query) { context =>
      Executor.batches(sqlOp, context).map(_.length.toLong).sum
    }
    typed shouldBe sqlCount

  private def sqlPlan(sql: String) =
    Sql.run(sql, Map("t" -> table)) match
      case QueryResult.Rows(result) => result
      case other => fail(s"expected rows for $sql, got $other")

  /** The pair columns a lowered filter stack names, or [[scala.None]] for any other tree. */
  private def namedSlots(filtered: Dataset[(Int, Int)]): Option[Set[PhysicalOp.Slot]] =
    val query = QueryContext.compatibility
    PhysicalPlanner
      .lower(filtered.plan, query)
      .flatMap(filterSlots)

  @annotation.tailrec
  private def filterSlots(
      op: PhysicalOp,
      acc: Set[PhysicalOp.Slot],
  ): Option[Set[PhysicalOp.Slot]] =
    op match
      case PhysicalOp.Filter(child, slot, _) => filterSlots(child, acc + slot)
      case PhysicalOp.Scan(PhysicalOp.Kind.Pairs, _) => Some(acc)
      case _ => None

  private def filterSlots(op: PhysicalOp): Option[Set[PhysicalOp.Slot]] =
    filterSlots(op, Set.empty)
