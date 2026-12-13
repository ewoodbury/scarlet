package com.ewoodbury.scarlet.execution
import com.ewoodbury.scarlet.core.{Partition, Plan, SortKind, TypedSort}
import com.ewoodbury.scarlet.execution.schema.*
import com.ewoodbury.scarlet.execution.schema.ColumnBinding.{
  NullAdmission,
  Operator,
  ReducerWitness,
  Side,
}
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * Typed sorts lower through [[ColumnarPlanner.lower]]: the shape string and the [[SortForm]] on
 * the root pin the kernel [[ColumnBinding]] tagged. [[PhysicalOp.Kind.Pairs]] is the kind of both
 * the int key sort and the value sort, so the root class is the tag check. A plan that stays
 * [[scala.None]] is one the binder refused. The binder-only facts stay here: the synthetic
 * Kind.Pairs and long-scan children [[SortLowering.lowerInt]] refuses without a plan, the layouts
 * the int sort refuses read straight from [[ColumnBinding.choose]], and the ask counter for the
 * mapValues above an int key sort.
 */
class TestSortBinding extends BindingSources:

  "SortLowering" should "ask the binder for an accepted int sort" in {
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "int key sort",
          TypedSort.plan[(Int, Int)](intPairs, SortKind.IntKey),
          "SortByIntKey(Scan)",
          sortBy(SortForm.SortByIntKey),
        ),
      ),
    )
  }

  it should "keep the accepted long, string, and value-desc classes" in {
    val Seq(intKey, value, _, _) = BindingCases.run(
      Seq(
        BindingCases.Case(
          "int key sort",
          TypedSort.plan[(Int, Int)](intPairs, SortKind.IntKey),
          "SortByIntKey(Scan)",
          sortBy(SortForm.SortByIntKey),
        ),
        BindingCases.Case(
          "int value sort",
          TypedSort.plan[(Int, Int)](intPairs, SortKind.IntValueDesc),
          "SortByIntValueDesc(Scan)",
          sortBy(SortForm.SortByIntValueDesc),
        ),
        BindingCases.Case(
          "long key sort",
          TypedSort.plan[(Long, Long)](longPairs, SortKind.LongKey),
          "SortByLongKey(Scan)",
          sortBy(SortForm.SortByLongKey),
        ),
        BindingCases.Case(
          "string key sort",
          TypedSort.plan[(String, Int)](stringPairs, SortKind.StringKey),
          "SortByStringKey(Scan)",
          sortBy(SortForm.SortByStringKey),
        ),
      ),
    )
    sortChild(intKey).kind shouldBe sortChild(value).kind
  }

  it should "not build an int sort from Kind.Pairs when the binder returns None" in {
    val triples = PhysicalOp.Scan(PhysicalOp.Kind.Triples, Seq.empty)
    val child = PhysicalOp.MapKey(PhysicalOp.Project(triples, (row: Int) => row), identity[Int])
    child.kind shouldBe PhysicalOp.Kind.Pairs
    Layout.known(child) shouldBe Layout.AssumedIntLong
    ColumnBinding.resetChooseCallsForTest()
    SortLowering.lowerInt(intPairs, _ => Some(child)).shouldBeEmpty
    ColumnBinding.chooseCallsForTest should be > 0
    ColumnBinding.asked(child, Operator.SortByIntKey).shouldBeEmpty
  }

  it should "return None for a layout the int sort refuses" in {
    refuse(pair(ColumnType.Int64, ColumnType.Int64))
    val assumed = Layout.AssumedIntLong match
      case Output.Columns(columns) => columns
      case Output.IntLongPairs(_) => fail("int-long map values are not an int sort")
      case Output.Opaque(reason) => fail(reason)
    refuse(assumed)

    ColumnBinding.resetChooseCallsForTest()
    val rows = Seq[Partition[_]](Partition(Seq(1L -> 2L)))
    val longScan = PhysicalOp.Scan(PhysicalOp.Kind.LongPairs, rows)
    SortLowering.lowerInt(intPairs, _ => Some(longScan)).shouldBeEmpty
    ColumnBinding.chooseCallsForTest should be > 0
  }

  it should "keep mapValues off an int key sort and on the value sort" in {
    val mapped = Plan.MapValuesOp(intPairs, (value: Int) => value + 1)
    ColumnarPlanner.lower(TypedSort.plan[(Int, Int)](mapped, SortKind.IntKey)).shouldBeEmpty
    ColumnBinding.chooseCallsForTest should be > 0
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "value sort over map values",
          TypedSort.plan[(Int, Int)](mapped, SortKind.IntValueDesc),
          "SortByIntValueDesc(MapValue(Scan))",
          sortBy(SortForm.SortByIntValueDesc),
        ),
      ),
    )
  }

  private def sortBy(form: SortForm): PhysicalOp => Unit =
    case PhysicalOp.Sort(_, found) => found shouldBe form
    case other => fail(s"expected a sort, got $other")

  private def sortChild(lowered: PhysicalOp): PhysicalOp = lowered match
    case PhysicalOp.Sort(child, _) => child
    case other => fail(s"expected a sort, got $other")

  private def refuse(layout: Vector[ColumnLayout]): Unit =
    ColumnBinding
      .choose(
        layout,
        Operator.SortByIntKey,
        ReducerWitness.NotApplicable,
        NullAdmission.Policy(NullPolicy.Nullable),
        Side.Inner,
      )
      .shouldBeEmpty

  private def pair(key: ColumnType, value: ColumnType): Vector[ColumnLayout] =
    Vector(ColumnLayout(key, NullPolicy.Nullable), ColumnLayout(value, NullPolicy.Nullable))
