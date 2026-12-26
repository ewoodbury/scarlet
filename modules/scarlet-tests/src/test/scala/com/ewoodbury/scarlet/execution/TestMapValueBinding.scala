package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.{ColumnPick, Expr, Plan, Rel, TypedKeyValue}
import com.ewoodbury.scarlet.execution.PlanInfo.Operator
import com.ewoodbury.scarlet.execution.schema.*
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * Same-type `mapValues` lower through [[PhysicalPlanner.lower]]: the shape string and the root
 * class pin the kernel [[PlanInfo]] tagged. The built class is [[PhysicalOp.MapValue]] for a
 * same-type map and [[PhysicalOp.IntLongMapValue]] for `Int => Long`; a plan that stays
 * [[scala.None]] is one the binder refused. The binder-only facts stay here: the
 * [[FunctionWitness]] specialization checks, the ask counters that tell "refused before the ask"
 * from "asked and refused", and the synthetic Kind.Pairs child the binders refuse without a plan.
 */
class TestMapValueBinding extends BindingSources:

  "MapValueBinding" should "ask the binder for an accepted int mapValues" in {
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "int mapValues",
          TypedKeyValue.mapValues(intPairs, (value: Int) => value + 1),
          "MapValue(Scan)",
          mapValue,
        ),
      ),
    )
  }

  it should "store mapValues as an opaque value project with the closure in the spec" in {
    val pairs = DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 1)
    val increment = (value: Int) => value + 1
    pairs.mapValues(increment).plan match
      case Plan.RelOp(
            Rel.Project(
              Rel.ElemScan(_),
              Vector((Expr.Opaque(stored, _, _, _), _)),
              Some(ColumnPick.Value),
            ),
            Vector(source),
            _,
          ) =>
        stored should be theSameInstanceAs increment
        source shouldBe pairs.plan
      case other => fail(s"expected an opaque value project, got $other")
    pairs.values.plan match
      case Plan.RelOp(Rel.Project(_, spec, Some(ColumnPick.Value)), _, _) =>
        spec shouldBe empty
      case other => fail(s"expected values with an empty spec, got $other")
    DatasetPlans.ofInts(Array(1, 2, 3), 1).map((value: Int) => value + 1).plan match
      case Plan.RelOp(Rel.Project(_, _, None), _, _) => ()
      case other => fail(s"expected an element map without a pick, got $other")
  }

  it should "ask for a long mapValues and a string-pair mapValues" in {
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "long mapValues",
          TypedKeyValue.mapValues(longPairs, (value: Long) => value + 1L),
          "MapValue(Scan)",
          mapValue,
        ),
        BindingCases.Case(
          "string-pair mapValues",
          TypedKeyValue.mapValues(stringPairs, (value: Int) => value + 1),
          "MapValue(Scan)",
          mapValue,
        ),
      ),
    )
  }

  it should "ask before widening an int value to long" in {
    val mapped =
      PhysicalPlanner.lower(TypedKeyValue.mapValues(intPairs, (value: Int) => value.toLong))
    mapped.map(_.shape) shouldBe Some("IntLongMapValue(Scan)")
    val root = mapped.getOrElse(fail("int mapValues to long did not lower"))
    root match
      case _: PhysicalOp.IntLongMapValue => ()
      case other => fail(s"expected IntLongMapValue, got $other")
    root.schema shouldBe KindTable.IntLong
    KindTable.known(root) should not be KindTable.AssumedIntLong
  }

  it should "recognize apply$mcJI$sp without calling the function" in {
    val bomb = new Function1[Int, Long]:
      def apply(value: Int): Long = throw new IllegalStateException("called")
    FunctionWitness.declaredIntToLong(bomb) shouldBe true
    FunctionWitness.declaredIntToLong((value: Int) => value + 1) shouldBe false
    FunctionWitness.declaredIntToLong((pair: (Int, Int)) => pair) shouldBe false
    FunctionWitness.declaredElement(PhysicalOp.Kind.Ints, (value: Int) => value.toLong) shouldBe
      false
  }

  it should "leave a string pair widened to long unasked" in {
    lower(TypedKeyValue.mapValues(stringPairs, (value: Int) => value.toLong)).shouldBeEmpty
    PlanInfo.chooseCallsForTest shouldBe 0
  }

  it should "leave mapValues above an int key map unasked" in {
    val keyed = TypedKeyValue.mapIntKey(intPairs, (key: Int) => key + 1)
    lower(TypedKeyValue.mapValues(keyed, (value: Int) => value + 1)).shouldBeEmpty
    PlanInfo.chooseCallsForTest shouldBe 0
    lower(TypedKeyValue.mapValues(keyed, (value: Int) => value.toLong)).shouldBeEmpty
    PlanInfo.chooseCallsForTest shouldBe 0
  }

  it should "not build a map value from Kind.Pairs when the binder returns None" in {
    val triples = PhysicalOp.Scan(PhysicalOp.Kind.Triples, Seq.empty)
    val child = PhysicalOp.MapKey(PhysicalOp.Project(triples, (row: Int) => row), identity[Int])
    child.kind shouldBe PhysicalOp.Kind.Pairs
    KindTable.known(child) shouldBe KindTable.AssumedIntLong
    KindTable.isIntLongProject(child) shouldBe false
    PlanInfo.resetChooseCallsForTest()
    PlanNarrow.mapValue(child, identity[Int]).shouldBeEmpty
    PlanInfo.chooseCallsForTest should be > 0
    PlanInfo.asked(child, Operator.MapValues).shouldBeEmpty
    PlanInfo.resetChooseCallsForTest()
    PlanNarrow.intLongMapValue(child, (v: Int) => v.toLong).shouldBeEmpty
    PlanInfo.chooseCallsForTest should be > 0
    PlanInfo.asked(child, Operator.IntLongMapValue).shouldBeEmpty
  }

  private def mapValue(op: PhysicalOp): Unit = op match
    case _: PhysicalOp.MapValue => ()
    case other => fail(s"expected a map value, got $other")

  private def lower(plan: Plan[?]): Option[PhysicalOp] = PhysicalPlanner.lower(plan)
