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
 * Typed sorts ask [[ColumnBinding]] before they build.
 *
 * An accepted sort goes through [[ColumnarPlanner.lower]]. The built class has to be the tag
 * [[ColumnBinding.choose]] returns for the child layout. [[PhysicalOp.Kind.Pairs]] is the kind of
 * both the int key sort and the value sort, so a kind match that ignores the tag cannot name the
 * class. A [[PhysicalOp.Kind.Pairs]] child whose layout the binder refuses stays [[scala.None]].
 * [[Describe.tag]] is not the check.
 */
class TestSortBinding extends BindingSources:

  "SortLowering" should "ask the binder for an accepted int sort" in {
    val lowered = ColumnarPlanner.lower(TypedSort.plan[(Int, Int)](intPairs, SortKind.IntKey))
    lowered.map(_.shape) shouldBe Some("SortByIntKey(Scan)")
    ColumnBinding.chooseCallsForTest should be > 0
    follows(lowered, Operator.SortByIntKey, KernelChoice.SortByIntKey)
  }

  it should "keep the accepted long, string, and value-desc classes" in {
    val intKey = ColumnarPlanner.lower(TypedSort.plan[(Int, Int)](intPairs, SortKind.IntKey))
    val value =
      ColumnarPlanner.lower(TypedSort.plan[(Int, Int)](intPairs, SortKind.IntValueDesc))
    follows(intKey, Operator.SortByIntKey, KernelChoice.SortByIntKey)
    follows(value, Operator.SortByIntValueDesc, KernelChoice.SortByIntValueDesc)
    sortChild(intKey).kind shouldBe sortChild(value).kind
    follows(
      ColumnarPlanner.lower(TypedSort.plan[(Long, Long)](longPairs, SortKind.LongKey)),
      Operator.SortByLongKey,
      KernelChoice.SortByLongKey,
    )
    follows(
      ColumnarPlanner.lower(TypedSort.plan[(String, Int)](stringPairs, SortKind.StringKey)),
      Operator.SortByStringKey,
      KernelChoice.SortByStringKey,
    )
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
    val valueSort =
      ColumnarPlanner.lower(TypedSort.plan[(Int, Int)](mapped, SortKind.IntValueDesc))
    sortClass(valueSort, "SortByIntValueDesc")
    valueSort.map(_.shape) shouldBe Some("SortByIntValueDesc(MapValue(Scan))")
  }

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

  /**
   * The class is the tag [[ColumnBinding.choose]] returns for the child the sort wrapped.
   * [[Describe.tag]] is not this comparison.
   */
  private def follows(
      lowered: Option[PhysicalOp],
      operator: Operator,
      tag: KernelChoice,
  ): Unit =
    sortClass(lowered, tag.tag)
    ColumnBinding.asked(sortChild(lowered), operator) shouldBe Some(tag)

  private def sortChild(lowered: Option[PhysicalOp]): PhysicalOp = lowered match
    case Some(PhysicalOp.Sort(child, SortForm.SortByIntKey)) => child
    case Some(PhysicalOp.Sort(child, SortForm.SortByIntValueDesc)) => child
    case Some(PhysicalOp.Sort(child, SortForm.SortByLongKey)) => child
    case Some(PhysicalOp.Sort(child, SortForm.SortByStringKey)) => child
    case other => fail(s"expected a sort, got $other")

  private def sortClass(lowered: Option[PhysicalOp], name: String): Unit =
    val found = lowered match
      case Some(PhysicalOp.Sort(_, SortForm.SortByIntKey)) => "SortByIntKey"
      case Some(PhysicalOp.Sort(_, SortForm.SortByIntValueDesc)) => "SortByIntValueDesc"
      case Some(PhysicalOp.Sort(_, SortForm.SortByLongKey)) => "SortByLongKey"
      case Some(PhysicalOp.Sort(_, SortForm.SortByStringKey)) => "SortByStringKey"
      case other => fail(s"expected $name, got $other")
    found shouldBe name
