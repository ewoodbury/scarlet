package com.ewoodbury.scarlet.execution
import com.ewoodbury.scarlet.core.{Partition, Plan, TypedJoin}
import com.ewoodbury.scarlet.execution.schema.*
import com.ewoodbury.scarlet.execution.schema.ColumnBinding.{
  NullAdmission,
  Operator,
  ReducerWitness,
  Side,
}
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * Filters lower through [[ColumnarPlanner.lower]]: the shape string and the [[PhysicalOp.Filter]]
 * root pin the kernel [[ColumnBinding]] tagged, and a plan that stays [[scala.None]] is one the
 * binder refused. The binder-only facts stay here: the synthetic Kind.Pairs child
 * [[FilterBinding.slot]] refuses without a plan, the one-slot-above-an-int-long-project case keeps
 * the [[ColumnBinding.choose]] cell for the layout the binder refuses, and the unprojected-join
 * case keeps the filterValues cell, which no plan in the suite reaches.
 */
class TestFilterBinding extends BindingSources:

  private val ints: Plan[Int] = Plan.Source(
    Seq(Partition(Seq(1, 2, 3))),
    Plan.SourceDescriptor.Ints,
  )

  private val bools: Plan[Boolean] = Plan.Source(
    Seq(Partition(Seq(true, false))),
    Plan.SourceDescriptor.Bools,
  )

  private val rightPairs: Plan[(Int, Int)] = Plan.Source(
    Seq(Partition(Seq((1, 100), (2, 200)))),
    Plan.SourceDescriptor.Pairs,
  )

  private val projected: Plan[(Int, Long)] = Plan.MapOp(
    TypedJoin.inner(intPairs, rightPairs, TypedJoin.hint(None)),
    (row: (Int, (Int, Int))) => (row._1, row._2._1.toLong),
  )

  "FilterBinding" should "ask the binder for an accepted int filterKeys" in {
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "int filterKeys",
          Plan.FilterKeysOp(intPairs, (key: Int) => key > 0),
          "FilterKey(Scan)",
          filter,
        ),
      ),
    )
  }

  it should "ask for filterValues, a whole-row filter, and the long and string slots" in {
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "int filterValues",
          Plan.FilterValuesOp(intPairs, (value: Int) => value > 0),
          "FilterValue(Scan)",
          filter,
        ),
        BindingCases.Case(
          "int row filter",
          Plan.FilterOp(intPairs, (pair: (Int, Int)) => pair._2 > 0),
          "FilterRow(Scan)",
          filter,
        ),
        BindingCases.Case(
          "long filterKeys",
          Plan.FilterKeysOp(longPairs, (key: Long) => key > 0L),
          "FilterKey(Scan)",
          filter,
        ),
        BindingCases.Case(
          "string filterKeys",
          Plan.FilterKeysOp(stringPairs, (key: String) => key.nonEmpty),
          "FilterKey(Scan)",
          filter,
        ),
      ),
    )
  }

  it should "ask for an int element filter and a boolean filter" in {
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "int element filter",
          Plan.FilterOp(ints, (value: Int) => value > 1),
          "Filter(Scan)",
          filter,
        ),
        BindingCases.Case(
          "boolean filter",
          Plan.FilterOp(bools, (value: Boolean) => value),
          "Filter(Scan)",
          filter,
        ),
      ),
    )
  }

  it should "not build a filter from Kind.Pairs when the binder returns None" in {
    val triples = PhysicalOp.Scan(PhysicalOp.Kind.Triples, Seq.empty)
    val child = PhysicalOp.MapKey(PhysicalOp.Project(triples, (row: Int) => row), identity[Int])
    child.kind shouldBe PhysicalOp.Kind.Pairs
    KindTable.known(child) shouldBe KindTable.AssumedIntLong
    KindTable.isIntLongProject(child) shouldBe false
    ColumnBinding.resetChooseCallsForTest()
    PlanNarrow.slotFilter(child, PhysicalOp.Slot.Key, (_: Int) => true).shouldBeEmpty
    ColumnBinding.chooseCallsForTest should be > 0
    ColumnBinding.asked(child, Operator.FilterKeys).shouldBeEmpty
  }

  it should "keep one slot above an int-long project the binder refuses" in {
    val lowered = ColumnarPlanner.lower(Plan.FilterKeysOp(projected, (key: Int) => key > 0))
    lowered.map(_.shape) shouldBe Some(
      "FilterKey(Project(HashJoin(Exchange(Scan), Exchange(Scan))))",
    )
    val child = filterChild(lowered)
    KindTable.isIntLongProject(child) shouldBe true
    KindTable.known(child) shouldBe KindTable.AssumedIntLong
    val columns = KindTable.AssumedIntLong match
      case Output.Columns(found) => found
      case Output.IntLongPairs(_) => fail("int-long map values are not AssumedIntLong")
      case Output.Opaque(reason) => fail(reason)
    ColumnBinding
      .choose(
        columns,
        Operator.FilterKeys,
        ReducerWitness.NotApplicable,
        NullAdmission.Policy(NullPolicy.Nullable),
        Side.Inner,
      )
      .shouldBeEmpty
    ColumnarPlanner
      .lower(Plan.FilterValuesOp(projected, (value: Long) => value >= 0L))
      .isDefined shouldBe true
  }

  it should "leave filterKeys on an unprojected int join empty" in {
    val joined = TypedJoin.inner(intPairs, rightPairs, TypedJoin.hint(None))
    val columns = Vector(
      ColumnLayout(ColumnType.Int32, NullPolicy.Nullable),
      ColumnLayout(ColumnType.Int32, NullPolicy.Nullable),
      ColumnLayout(ColumnType.Int32, NullPolicy.Nullable),
    )
    ColumnBinding
      .choose(
        columns,
        Operator.FilterValues,
        ReducerWitness.NotApplicable,
        NullAdmission.Policy(NullPolicy.Nullable),
        Side.Inner,
      )
      .shouldBeEmpty
    ColumnarPlanner
      .lower(Plan.FilterKeysOp(joined, (key: Int) => key > 0))
      .shouldBeEmpty
    val row =
      ColumnarPlanner.lower(Plan.FilterOp(joined, (pair: (Int, (Int, Int))) => pair._1 > 0))
    row.map(_.shape) shouldBe Some(
      "FilterTripleRow(HashJoin(Exchange(Scan), Exchange(Scan)))",
    )
    row match
      case Some(PhysicalOp.Filter(_, PhysicalOp.Slot.TripleRow, _)) => ()
      case other => fail(s"expected a triple-row filter, got $other")
  }

  private def filter(op: PhysicalOp): Unit = op match
    case _: PhysicalOp.Filter => ()
    case other => fail(s"expected Filter, got $other")

  private def filterChild(lowered: Option[PhysicalOp]): PhysicalOp = lowered match
    case Some(PhysicalOp.Filter(child, _, _)) => child
    case other => fail(s"expected a filter, got $other")
