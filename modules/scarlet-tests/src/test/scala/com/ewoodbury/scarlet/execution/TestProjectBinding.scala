package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.{Partition, Plan}
import com.ewoodbury.scarlet.execution.schema.*
import com.ewoodbury.scarlet.execution.schema.ColumnBinding.{
  NullAdmission,
  Operator,
  ReducerWitness,
  Side,
}
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * Same-type element maps lower through [[ColumnarPlanner.lower]]: one map builds
 * [[PhysicalOp.Pipeline]] or [[PhysicalOp.Project]] with the shape the [[ColumnBinding]] tag
 * named, and a plan that stays [[scala.None]] is one the binder or the function witness refused.
 * The binder-only facts stay here: the layout cells [[ColumnBinding.choose]] answers for an
 * [[scala.None]] map, which no plan shows, the ask counters that tell "refused before the ask"
 * from "asked and refused", and the synthetic Kind.Pairs child the project binder refuses without
 * a plan.
 */
class TestProjectBinding extends BindingSources:

  private val ints: Plan[Int] = Plan.Source(
    Seq(Partition(Seq(1, 2, 3))),
    Plan.SourceDescriptor.Ints,
  )

  private val longs: Plan[Long] = Plan.Source(
    Seq(Partition(Seq(1L, 2L, 3L))),
    Plan.SourceDescriptor.Longs,
  )

  private val doubles: Plan[Double] = Plan.Source(
    Seq(Partition(Seq(1.0, 2.0))),
    Plan.SourceDescriptor.Doubles,
  )

  private val strings: Plan[String] = Plan.Source(
    Seq(Partition(Seq("a", "b"))),
    Plan.SourceDescriptor.Strings,
  )

  private val bools: Plan[Boolean] = Plan.Source(
    Seq(Partition(Seq(true, false))),
    Plan.SourceDescriptor.Bools,
  )

  "ProjectBinding" should "ask the binder for an accepted int map" in {
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "int map",
          Plan.MapOp(ints, (value: Int) => value + 1),
          "Pipeline1(Scan)",
          pipeline,
        ),
      ),
    )
  }

  it should "ask for a long, double, and string map" in {
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "long map",
          Plan.MapOp(longs, (value: Long) => value + 1L),
          "Pipeline1(Scan)",
          pipeline,
        ),
        BindingCases.Case(
          "double map",
          Plan.MapOp(doubles, (value: Double) => value + 1.0),
          "Pipeline1(Scan)",
          pipeline,
        ),
        BindingCases.Case(
          "string map",
          Plan.MapOp(strings, (value: String) => value + "!"),
          "Pipeline1(Scan)",
          pipeline,
        ),
      ),
    )
  }

  it should "ask for a pipeline of two int maps" in {
    val twice = Plan.MapOp(
      Plan.MapOp(ints, (value: Int) => value + 1),
      (value: Int) => value + 2,
    )
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "two int maps",
          twice,
          "Pipeline2(Scan)",
          pipeline,
        ),
      ),
    )
  }

  it should "keep a filter beside a same-type map on the pipeline tag" in {
    val mixed = Plan.MapOp(
      Plan.FilterOp(ints, (value: Int) => value > 0),
      (value: Int) => value + 1,
    )
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "filter beside map",
          mixed,
          "Pipeline2(Scan)",
          pipeline,
        ),
      ),
    )
  }

  it should "leave an int value widened to long unasked" in {
    ColumnarPlanner.lower(Plan.MapOp(ints, (value: Int) => value.toLong)).shouldBeEmpty
    ColumnBinding.chooseCallsForTest shouldBe 0
    choose(Vector(ColumnLayout(ColumnType.Int32, NullPolicy.Nullable)), Operator.Project) shouldBe
      Some(KernelChoice.Project)
  }

  it should "leave a boolean map empty" in {
    ColumnarPlanner.lower(Plan.MapOp(bools, (value: Boolean) => !value)).shouldBeEmpty
    val column = Vector(ColumnLayout(ColumnType.Bool, NullPolicy.Nullable))
    choose(column, Operator.Project).shouldBeEmpty
    choose(column, Operator.Pipeline).shouldBeEmpty
  }

  it should "not build a project from Kind.Pairs when the binder returns None" in {
    val triples = PhysicalOp.Scan(PhysicalOp.Kind.Triples, Seq.empty)
    val child = PhysicalOp.MapKey(PhysicalOp.Project(triples, (row: Int) => row), identity[Int])
    child.kind shouldBe PhysicalOp.Kind.Pairs
    Layout.known(child) shouldBe Layout.AssumedIntLong
    PhysicalSchema.isIntLongProject(child) shouldBe false
    ColumnBinding.resetChooseCallsForTest()
    ProjectBinding.project(child, (row: Int) => row).shouldBeEmpty
    ColumnBinding.chooseCallsForTest should be > 0
    ColumnBinding.asked(child, Operator.Project).shouldBeEmpty
    ColumnBinding.resetChooseCallsForTest()
    ProjectBinding
      .pipeline(child, List.fill(2)(ColumnarPlanner.ElementStep.Filter((_: Any) => true)))
      .shouldBeEmpty
    ColumnBinding.chooseCallsForTest should be > 0
    ColumnBinding.asked(child, Operator.Pipeline).shouldBeEmpty
  }

  it should "keep an int-pair project off this ask" in {
    val mapped = ColumnarPlanner.lower(Plan.MapOp(intPairs, (row: (Int, Int)) => row))
    mapped.map(_.shape) shouldBe Some("Project(Scan)")
    mapped match
      case Some(_: PhysicalOp.Project) => ()
      case other => fail(s"expected a project, got $other")
    ColumnBinding.chooseCallsForTest shouldBe 0
  }

  private def pipeline(op: PhysicalOp): Unit = op match
    case _: PhysicalOp.Pipeline => ()
    case other => fail(s"expected a pipeline, got $other")

  private def choose(
      layout: Vector[ColumnLayout],
      operator: Operator,
  ): Option[KernelChoice] =
    ColumnBinding.choose(
      layout,
      operator,
      ReducerWitness.NotApplicable,
      NullAdmission.Policy(NullPolicy.Nullable),
      Side.Inner,
    )
