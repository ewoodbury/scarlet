package com.ewoodbury.scarlet.execution
import com.ewoodbury.scarlet.core.Plan
import com.ewoodbury.scarlet.execution.schema.*
import com.ewoodbury.scarlet.execution.schema.ColumnBinding.Operator
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * Same-type `mapValues` lower through [[ColumnarPlanner.lower]]: the shape string and the root
 * class pin the kernel [[ColumnBinding]] tagged. The built class is [[PhysicalOp.MapValue]] for a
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
          Plan.MapValuesOp(intPairs, (value: Int) => value + 1),
          "MapValue(Scan)",
          mapValue,
        ),
      ),
    )
  }

  it should "ask for a long mapValues and a string-pair mapValues" in {
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "long mapValues",
          Plan.MapValuesOp(longPairs, (value: Long) => value + 1L),
          "MapValue(Scan)",
          mapValue,
        ),
        BindingCases.Case(
          "string-pair mapValues",
          Plan.MapValuesOp(stringPairs, (value: Int) => value + 1),
          "MapValue(Scan)",
          mapValue,
        ),
      ),
    )
  }

  it should "ask before widening an int value to long" in {
    val mapped = ColumnarPlanner.lower(Plan.MapValuesOp(intPairs, (value: Int) => value.toLong))
    mapped.map(_.shape) shouldBe Some("IntLongMapValue(Scan)")
    val root = mapped.getOrElse(fail("int mapValues to long did not lower"))
    root match
      case _: PhysicalOp.IntLongMapValue => ()
      case other => fail(s"expected IntLongMapValue, got $other")
    root.schema shouldBe KindTable.IntLong
    KindTable.known(root) should not be KindTable.AssumedIntLong
    KindTable.known(root) should not be KindTable.ProbeSum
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
    lower(Plan.MapValuesOp(stringPairs, (value: Int) => value.toLong)).shouldBeEmpty
    ColumnBinding.chooseCallsForTest shouldBe 0
  }

  it should "leave mapValues above an int key map unasked" in {
    val keyed = Plan.MapIntKeyOp(intPairs, (key: Int) => key + 1)
    lower(Plan.MapValuesOp(keyed, (value: Int) => value + 1)).shouldBeEmpty
    ColumnBinding.chooseCallsForTest shouldBe 0
    lower(Plan.MapValuesOp(keyed, (value: Int) => value.toLong)).shouldBeEmpty
    ColumnBinding.chooseCallsForTest shouldBe 0
  }

  it should "not build a map value from Kind.Pairs when the binder returns None" in {
    val triples = PhysicalOp.Scan(PhysicalOp.Kind.Triples, Seq.empty)
    val child = PhysicalOp.MapKey(PhysicalOp.Project(triples, (row: Int) => row), identity[Int])
    child.kind shouldBe PhysicalOp.Kind.Pairs
    KindTable.known(child) shouldBe KindTable.AssumedIntLong
    KindTable.isIntLongProject(child) shouldBe false
    ColumnBinding.resetChooseCallsForTest()
    PlanNarrow.mapValue(child, identity[Int]).shouldBeEmpty
    ColumnBinding.chooseCallsForTest should be > 0
    ColumnBinding.asked(child, Operator.MapValues).shouldBeEmpty
    ColumnBinding.resetChooseCallsForTest()
    PlanNarrow.intLongMapValue(child, (v: Int) => v.toLong).shouldBeEmpty
    ColumnBinding.chooseCallsForTest should be > 0
    ColumnBinding.asked(child, Operator.IntLongMapValue).shouldBeEmpty
  }

  private def mapValue(op: PhysicalOp): Unit = op match
    case _: PhysicalOp.MapValue => ()
    case other => fail(s"expected a map value, got $other")

  private def lower(plan: Plan[_]): Option[PhysicalOp] = ColumnarPlanner.lower(plan)
