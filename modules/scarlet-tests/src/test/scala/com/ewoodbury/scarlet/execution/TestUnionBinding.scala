package com.ewoodbury.scarlet.execution
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Partition, Plan, TypedSet}
import com.ewoodbury.scarlet.execution.PlanInfo.Operator
import com.ewoodbury.scarlet.execution.schema.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * `union` lowers through [[PhysicalPlanner.lower]]: the shape string and the [[PhysicalOp.Union]]
 * root pin the kernel [[PlanInfo]] tagged for both children, and a plan that stays [[scala.None]]
 * is one the binder refused. The same [[PhysicalOp.Kind]] with two layouts stays unbound. A joined
 * sum publishes [[PhysicalOp.Kind.Columns]]; a triple project is [[KindTable.AssumedIntLong]];
 * that union stays unbound and the row path keeps the result. The binder-only facts stay here: the
 * synthetic two-layout children [[PlanSort.lower]] refuses without a plan, and the ask counters
 * that show a union was consulted before it was refused.
 */
class TestUnionBinding
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with RowPathSupport:

  private val originalConf = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(originalConf.copy(columnarExecution = true, threadPoolSize = 1))
    ScarletRuntime.get.shuffle.clear()
    PlanInfo.resetChooseCallsForTest()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(originalConf)
    super.afterEach()

  "union" should "ask the binder for an accepted int pair union" in {
    val left = DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 1)
    val right = DatasetPlans.ofIntPairs(Array(2, 3), Array(20, 30), 1)
    val united = left.union(right)
    val lowered = PhysicalPlanner.lower(united.plan)
    lowered.map(_.shape) shouldBe Some("Union(Scan, Scan)")
    unionRoot(lowered)
    val ran = TypedActs.tryRun(united.plan).getOrElse(fail("int pair union did not run"))
    val expected = row(united.collect().toList)
    ran.flatMap(_.data).toList shouldBe expected
    ScarletRuntime.get.shuffle.clear()
    united.collect().toList shouldBe expected
  }

  it should "ask the binder before refusing int pairs union long pairs" in {
    val ints = DatasetPlans.ofIntPairs(Array(1), Array(10), 1).plan
    val longs = DatasetPlans.ofLongPairs(Array(1L), Array(10L), 1).plan
    PhysicalPlanner.lower(TypedSet.union[(Int, Int)](ints, erase(longs))) shouldBe
      Option.empty[PhysicalOp]
    PlanInfo.chooseCallsForTest should be > 0
  }

  it should "refuse one kind when the two layouts differ" in {
    val leftPlan = Plan.Source(Seq.empty[Partition[Int]], Plan.SourceDescriptor.Pairs)
    val rightPlan = Plan.Source(Seq.empty[Partition[Int]], Plan.SourceDescriptor.Ints)
    val triples = PhysicalOp.Scan(PhysicalOp.Kind.Triples, Seq.empty)
    val projected = PhysicalOp.Project(triples, (row: Int) => row)
    val scan = PhysicalOp.Scan(PhysicalOp.Kind.Triples, Seq.empty)
    projected.kind shouldBe scan.kind
    KindTable.known(projected) shouldBe KindTable.AssumedIntLong
    KindTable.known(scan) should not be KindTable.known(projected)
    PlanInfo.resetChooseCallsForTest()
    PlanSort
      .lower(
        leftPlan,
        rightPlan,
        childFor(leftPlan, projected, scan),
      )
      .shouldBeEmpty
    PlanInfo.chooseCallsForTest should be > 0
    PlanInfo.asked(projected, Operator.Union) shouldBe Some(KernelChoice.Union)
    PlanInfo.asked(scan, Operator.Union) shouldBe Some(KernelChoice.Union)
  }

  it should "keep a joined sum union a triple project on the row path" in {
    val left = DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 2)
    val right = DatasetPlans.ofIntPairs(Array(1, 2), Array(100, 200), 2)
    val joined = left.join(right)
    val sum = joined.sumJoinLeft
    val project = joined.map { case (key, (leftValue, _)) => (key, leftValue.toLong) }
    differentKinds(sum.plan, project.plan)
    onRows(sum.union(project))
    onRows(project.union(sum))
    onRows(sum.union(sum))
  }

  it should "refuse an inner join union a left outer join" in {
    val left = DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 1)
    val right = DatasetPlans.ofIntPairs(Array(1), Array(100), 1)
    val inner = left.join(right).plan
    val outer = left.leftOuterJoin(right).plan
    PlanInfo.resetChooseCallsForTest()
    PhysicalPlanner.lower(
      TypedSet.union[(Int, (Int, Int))](inner, erase(outer)),
    ) shouldBe Option.empty[PhysicalOp]
    PlanInfo.chooseCallsForTest should be > 0
  }

  it should "keep a union of two left outer joins" in {
    val left = DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 1)
    val right = DatasetPlans.ofIntPairs(Array(1), Array(100), 1)
    val outer = left.leftOuterJoin(right)
    val united = outer.union(outer)
    val lowered = PhysicalPlanner.lower(united.plan)
    lowered.map(_.shape).getOrElse(fail("outer union did not lower")) should startWith("Union(")
    unionRoot(lowered)
    TypedActs.tryRun(united.plan).isDefined shouldBe true
    val expected = row(united.collect().toList)
    ScarletRuntime.get.shuffle.clear()
    united.collect().toList should contain theSameElementsAs expected
  }

  /**
   * Joined sum and triple project. Different kinds. [[onRows]] keeps the result on the row path
   * unless the union lowers.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private def differentKinds(leftPlan: Plan[?], rightPlan: Plan[?]): Unit =
    val left = PhysicalPlanner.lower(leftPlan).getOrElse(fail("left child did not lower"))
    val right = PhysicalPlanner.lower(rightPlan).getOrElse(fail("right child did not lower"))
    left match
      case _: PhysicalOp.WideProject => ()
      case other => fail(s"expected a wide project, got $other")
    right match
      case _: PhysicalOp.Project => ()
      case other => fail(s"expected Project, got $other")
    left.kind shouldBe PhysicalOp.Kind.Columns
    left.kind == right.kind shouldBe false

  /**
   * Unbound, or a lowered union whose schema is `[Int32, Int64]` and whose `tryRun` returns the
   * row rows. A sum on the left must not throw. A project on the left must not report three
   * `Int32` columns. [[onRows]] asks the binder.
   */
  /**
   * The joined sum and the triple project do not bind: the sum's wide output is not the plan's
   * element, and a wide child does not reach [[PlanInfo.choose]]. The union stays unbound and the
   * row path keeps the result.
   */
  private def onRows(united: Dataset[(Int, Long)]): Unit =
    PlanInfo.resetChooseCallsForTest()
    PhysicalPlanner.lower(united.plan) shouldBe Option.empty[PhysicalOp]
    PlanInfo.chooseCallsForTest shouldBe 0
    TypedActs.tryRun(united.plan) shouldBe
      Option.empty[Seq[Partition[(Int, Long)]]]
    ScarletRuntime.get.shuffle.clear()
    val expected = row(united.collect().toList)
    united.collect().toList should contain theSameElementsAs expected

  /** The callback sees the same left plan object [[PlanSort.lower]] was given. */
  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private def childFor(
      leftPlan: Plan[?],
      projected: PhysicalOp,
      scan: PhysicalOp,
  )(plan: Plan[?]): Option[PhysicalOp] =
    if plan eq leftPlan then Some(projected) else Some(scan)

  private def unionRoot(lowered: Option[PhysicalOp]): Unit = lowered match
    case Some(_: PhysicalOp.Union) => ()
    case other => fail(s"expected Union, got $other")

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def erase[A](plan: Plan[?]): Plan[A] =
    plan.asInstanceOf[Plan[A]]
