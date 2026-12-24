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
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Parity pins for the typed intersect and except before they move onto the kindless node (70). A
 * typed set op stores `Rel.Intersect`/`Rel.Except` over two `ElemScan` placeholders; the wide
 * branch of [[TypedSet]] stores the same node over real wide rels, and SQL's set ops never build
 * these nodes at all (they lower through the wide tree). The rules of [[Optimize]] must leave the
 * typed plan unchanged, the typed rows must equal the SQL twin's rows — first-seen left order,
 * dedup, and multiplicity under `all` — and the plan-level readers must keep answering what the
 * kinded arms answer: [[WideFields]]' child walk for a set op over wide sources and [[RelOf]]'s
 * column tree staying false. These pins hold before the kind field is removed and after: the
 * execution path is the same `rowSet`, so the results, order, and routing cannot move.
 */
class TestSetOpKindlessParity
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

  private def ints: Dataset[Int] = DatasetPlans.fromIterable(Seq(1, 2, 3, 2), 2)
  private def subset: Dataset[Int] = DatasetPlans.fromIterable(Seq(2, 3), 2)

  private def table: Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.ints("v", Array(1, 2, 3, 2))), 2)

  private def narrowTable: Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.ints("v", Array(2, 3))), 2)

  "the typed intersect and except" should "reach Optimize unchanged" in {
    // The rules run over the typed plan and it comes out unchanged: a plain set op carries no
    // rewrite, the way the kinded plan carried none.
    Optimize.simplify(relOf(ints.intersect(subset))) shouldBe relOf(ints.intersect(subset))
    Optimize.simplify(relOf(ints.except(subset))) shouldBe relOf(ints.except(subset))
  }

  it should "return the SQL twin's rows, duplicates kept once" in {
    ints.intersect(subset).collect().toList.sorted shouldBe
      sqlRows("select v from t intersect select v from u").sorted
    ints.except(subset).collect().toList.sorted shouldBe
      sqlRows("select v from t except select v from u").sorted
    ints.intersect(subset).collect().toList.sorted shouldBe Seq(2, 3)
    ints.except(subset).collect().toList.sorted shouldBe Seq(1)
  }

  it should "keep or subtract copies by multiplicity under all" in {
    // The left holds two copies of 2 and one of 3, the right one of each: intersect all keeps
    // one copy of each, except all keeps the leftover copy of 2.
    ints.intersect(subset, all = true).collect().toList.sorted shouldBe Seq(2, 3)
    ints.except(subset, all = true).collect().toList.sorted shouldBe Seq(1, 2)
    ints.intersect(subset, all = true).collect().toList.sorted shouldBe
      sqlRows("select v from t intersect all select v from u").sorted
    ints.except(subset, all = true).collect().toList.sorted shouldBe
      sqlRows("select v from t except all select v from u").sorted
  }

  it should "match the row path on the same rows" in {
    val shared = ints.intersect(subset).collect()
    shared shouldBe onRows(ints.intersect(subset).collect())
    shared.toList.sorted shouldBe Seq(2, 3)
    val dropped = ints.except(subset).collect()
    dropped shouldBe onRows(ints.except(subset).collect())
    dropped.toList shouldBe Seq(1)
  }

  it should "stay empty on both routes when a side is empty" in {
    val empty = DatasetPlans.fromIterable(Seq.empty[Int], 2)
    ints.intersect(empty).collect() shouldBe Seq.empty[Int]
    ints.intersect(empty).collect() shouldBe onRows(ints.intersect(empty).collect())
    empty.except(subset).collect() shouldBe Seq.empty[Int]
  }

  it should "keep the plan-level readers answering what the kinded arms answered" in {
    // The 69 lesson: the plan-level child walk answers for a typed set op over wide sources,
    // sortColumn reads the same lookup, and the column tree stays false for the typed rel.
    RelOf.columnTree(relOf(ints.intersect(subset))) shouldBe false
    RelOf.columnTree(relOf(ints.except(subset))) shouldBe false
    val fields = Vector(ColumnField("k", ColumnKind.Int32))
    val shared = typedDistinct.intersect(typedDistinct)
    WideFields.known(shared.plan) shouldBe Some(fields)
    noException should be thrownBy shared.sortColumn(0, descending = false)
    val dropped = typedDistinct.except(typedDistinct)
    WideFields.known(dropped.plan) shouldBe Some(fields)
    noException should be thrownBy dropped.sortColumn(0, descending = false)
  }

  /** A wide-row source wrapped as a typed distinct, the shape 69's pins use. */
  private def typedDistinct: Dataset[Row] =
    val source = DatasetPlans.ofColumns(Vector(WideInput.ints("k", Array(1, 2, 3))), 2)
    DatasetPlans(Plan.RelOp[Row](Rel.Distinct(Rel.ElemScan()), Vector(source.plan)))

  private def relOf(collection: Dataset[?]): Rel =
    collection.plan match
      case Plan.RelOp(rel, _) => rel
      case other => fail(s"expected a relational plan, got $other")

  private def sqlPlan(sql: String) =
    Sql.run(sql, Map("t" -> table, "u" -> narrowTable)) match
      case QueryResult.Rows(result) => result
      case other => fail(s"expected rows for $sql, got $other")

  private def sqlRows(sql: String): List[Int] =
    sqlPlan(sql)
      .collect()
      .toList
      .map(row =>
        row.cells.lift(0) match
          case Some(Cell.Int32(value)) => value
          case Some(Cell.Int64(value)) => value.toInt
          case other => fail(s"expected a numeric cell, got $other"),
      )

  private def onRows[A](body: => A): A =
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally EngineConfig.set(saved)
