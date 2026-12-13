package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.schema.*
import com.ewoodbury.scarlet.execution.schema.ColumnBinding.Operator
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * `groupByKey`, `distinct`, `keys`, and `values` lower through [[ColumnarPlanner.lower]]: the
 * shape string and the root class (an [[AggForm.GroupByKey]] agg, a [[PhysicalOp.Dedupe]], a
 * [[PhysicalOp.Column]]) pin the kernel [[ColumnBinding]] tagged, and a plan that stays
 * [[scala.None]] is one the binder refused. A map above the group stays [[AggForm.GroupedDecode]];
 * it is not a columnar project over that decode. The binder-only facts stay here: the synthetic
 * column, Kind.Pairs, and Kind.Ints children [[PlanAggregate.group]], [[DistinctLowering.apply]], and
 * [[PlanAggregate.project]] refuse without a plan.
 */
class TestGroupBinding extends BindingSources:

  private val ints: Plan[Int] = Plan.Source(
    Seq(Partition(Seq(1, 2, 1))),
    Plan.SourceDescriptor.Ints,
  )

  private val strings: Plan[String] = Plan.Source(
    Seq(Partition(Seq("b", "a", "b"))),
    Plan.SourceDescriptor.Strings,
  )

  private val mapIntKey: Plan[(Int, Int)] =
    Plan.MapIntKeyOp(intPairs, (key: Int) => key + 1)

  "groupByKey" should "ask the binder for an accepted int group" in {
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "int group",
          TypedAggregate.group(intPairs),
          "GroupByKey(Exchange(Scan))",
          groupBy,
        ),
      ),
    )
  }

  it should "keep the accepted long and string group classes" in {
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "long group",
          TypedAggregate.group(longPairs),
          "GroupByKey(Exchange(Scan))",
          groupBy,
        ),
        BindingCases.Case(
          "string group",
          TypedAggregate.group(stringPairs),
          "GroupByKey(Exchange(Scan))",
          groupBy,
        ),
      ),
    )
  }

  it should "ask before refusing a column the group does not run" in {
    val rows = Seq[Partition[_]](Partition(Seq(1)))
    val column = PhysicalOp.Scan(PhysicalOp.Kind.Ints, rows)
    PlanAggregate.group(column).shouldBeEmpty
    ColumnBinding.chooseCallsForTest should be > 0
  }

  it should "refuse Kind.Pairs when the binder does not tag a group" in {
    val child =
      PhysicalOp.MapKey(
        PhysicalOp.Project(PhysicalOp.Scan(PhysicalOp.Kind.Triples, Seq.empty), (row: Int) => row),
        identity[Int],
      )
    child.kind shouldBe PhysicalOp.Kind.Pairs
    ColumnBinding.resetChooseCallsForTest()
    PlanAggregate.group(child).shouldBeEmpty
    ColumnBinding.chooseCallsForTest should be > 0
    ColumnBinding.asked(child, Operator.GroupByKey).shouldBeEmpty
  }

  "distinct" should "ask the binder for an accepted int column" in {
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "int distinct",
          TypedDistinct.plan[Int](ints),
          "Dedupe(Exchange(Scan))",
          dedupe,
        ),
      ),
    )
  }

  it should "keep an accepted string distinct" in {
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "string distinct",
          TypedDistinct.plan[String](strings),
          "Dedupe(Exchange(Scan))",
          dedupe,
        ),
      ),
    )
  }

  it should "refuse Kind.Ints when the grouped layout is not a column" in {
    val child =
      PhysicalOp.Agg(
        PhysicalOp.Scan(PhysicalOp.Kind.Ints, Seq.empty),
        AggForm.GroupedDecode,
        AggKind.GroupByKey,
      )
    child.kind shouldBe PhysicalOp.Kind.Ints
    Layout.known(child) shouldBe Layout.Grouped
    DistinctLowering.apply(child).shouldBeEmpty
    ColumnBinding.asked(child, Operator.Distinct).shouldBeEmpty
  }

  "keys and values" should "ask the binder and keep Column" in {
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "int keys",
          TypedKeyValue.keys(intPairs),
          "Key(Scan)",
          aColumn,
        ),
        BindingCases.Case(
          "int values",
          TypedKeyValue.values(intPairs),
          "Value(Scan)",
          aColumn,
        ),
      ),
    )
  }

  it should "refuse keys of Kind.Pairs when the binder does not tag a column" in {
    val child =
      PhysicalOp.MapKey(
        PhysicalOp.Project(PhysicalOp.Scan(PhysicalOp.Kind.Triples, Seq.empty), (row: Int) => row),
        identity[Int],
      )
    child.kind shouldBe PhysicalOp.Kind.Pairs
    ColumnBinding.resetChooseCallsForTest()
    PlanAggregate.project(intPairs, 0, _ => Some(child)).shouldBeEmpty
    ColumnBinding.chooseCallsForTest should be > 0
    ColumnBinding.asked(child, Operator.Keys).shouldBeEmpty
  }

  it should "keep keys of groupByKey on the count witness" in {
    BindingCases.run(
      Seq(
        BindingCases.Case(
          "int keys of group",
          TypedKeyValue.keys(TypedAggregate.group(intPairs)),
          "Key(CountByKey(Exchange(Scan)))",
          aColumn,
        ),
        BindingCases.Case(
          "long keys of group",
          TypedKeyValue.keys(TypedAggregate.group(longPairs)),
          "Key(CountByKey(Exchange(Scan)))",
          aColumn,
        ),
        BindingCases.Case(
          "string keys of group",
          TypedKeyValue.keys(TypedAggregate.group(stringPairs)),
          "Key(CountByKey(Exchange(Scan)))",
          aColumn,
        ),
      ),
    )
  }

  it should "keep accepted long, string, and mapIntKey projections" in {
    val slotted = Plan.FilterKeysOp(mapIntKey, (key: Int) => key > 0)
    BindingCases.run(
      Seq(
        BindingCases.Case("long keys", TypedKeyValue.keys(longPairs), "Key(Scan)", aColumn),
        BindingCases.Case("long values", TypedKeyValue.values(longPairs), "Value(Scan)", aColumn),
        BindingCases.Case("string keys", TypedKeyValue.keys(stringPairs), "Key(Scan)", aColumn),
        BindingCases.Case(
          "string values",
          TypedKeyValue.values(stringPairs),
          "Value(Scan)",
          aColumn,
        ),
        BindingCases.Case(
          "mapIntKey keys",
          TypedKeyValue.keys(mapIntKey),
          "Key(MapKey(Scan))",
          aColumn,
        ),
        BindingCases.Case(
          "mapIntKey values",
          TypedKeyValue.values(mapIntKey),
          "Value(MapKey(Scan))",
          aColumn,
        ),
        BindingCases.Case(
          "slotted keys",
          TypedKeyValue.keys(slotted),
          "Key(FilterKey(MapKey(Scan)))",
          aColumn,
        ),
        BindingCases.Case(
          "slotted values",
          TypedKeyValue.values(slotted),
          "Value(FilterKey(MapKey(Scan)))",
          aColumn,
        ),
      ),
    )
  }

  "a map above groupByKey" should "stay GroupedDecode and not a columnar project" in {
    val mapped = Plan.MapOp(
      TypedAggregate.group(intPairs),
      (row: (Int, Iterable[Int])) => row._1,
    )
    val lowered = ColumnarPlanner.lower(mapped)
    val root = lowered.getOrElse(fail("map above groupByKey stayed on rows"))
    root match
      case PhysicalOp.Agg(PhysicalOp.Agg(_, AggForm.GroupByKey, _), AggForm.GroupedDecode, _) => ()
      case _: PhysicalOp.Project => fail("columnar project over GroupedDecode")
      case other => fail(s"expected GroupedDecode, got $other")
    root.shape shouldBe "GroupedDecode(GroupByKey(Exchange(Scan)))"
    Layout.known(root) shouldBe Layout.Grouped
    ColumnarPlanner
      .lower(TypedKeyValue.values(TypedAggregate.group(intPairs)))
      .shouldBeEmpty
  }

  private def groupBy(op: PhysicalOp): Unit = op match
    case PhysicalOp.Agg(_, AggForm.GroupByKey, _) => ()
    case other => fail(s"expected a group, got $other")

  private def dedupe(op: PhysicalOp): Unit = op match
    case _: PhysicalOp.Dedupe => ()
    case other => fail(s"expected a dedupe, got $other")

  private def aColumn(op: PhysicalOp): Unit = op match
    case _: PhysicalOp.Column => ()
    case other => fail(s"expected a column, got $other")
