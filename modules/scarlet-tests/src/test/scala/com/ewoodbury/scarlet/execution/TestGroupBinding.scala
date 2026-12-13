package com.ewoodbury.scarlet.execution
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.schema.*
import com.ewoodbury.scarlet.execution.schema.ColumnBinding.Operator
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * `groupByKey`, `distinct`, `keys`, and `values` ask [[ColumnBinding]] before they build.
 *
 * An accepted plan goes through [[ColumnarPlanner.lower]]. The built class has to be the tag
 * [[ColumnBinding.choose]] returns for the child layout. A child whose [[PhysicalOp.Kind]] the arm
 * accepts, and whose layout the binder refuses, stays [[scala.None]]. [[Describe.tag]] is not the
 * check. A map above the group stays [[PhysicalOp.GroupedDecode]]. It is not a columnar project
 * over that decode.
 */
class TestGroupBinding extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = ScarletConf.get

  private val intPairs: Plan[(Int, Int)] = Plan.Source(
    Seq(Partition(Seq((1, 10), (2, 20)))),
    Plan.SourceDescriptor.Pairs,
  )

  private val longPairs: Plan[(Long, Long)] = Plan.Source(
    Seq(Partition(Seq((1L, 10L), (2L, 20L)))),
    Plan.SourceDescriptor.LongPairs,
  )

  private val stringPairs: Plan[(String, Int)] = Plan.Source(
    Seq(Partition(Seq("b" -> 2, "a" -> 1))),
  )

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

  override def beforeEach(): Unit =
    super.beforeEach()
    ScarletConf.set(originalConf.copy(columnarExecution = true))
    ColumnBinding.resetChooseCallsForTest()

  override def afterEach(): Unit =
    ScarletConf.set(originalConf)
    ()

  "groupByKey" should "ask the binder for an accepted int group" in {
    val lowered = ColumnarPlanner.lower(TypedAggregate.group(intPairs))
    lowered.map(_.shape) shouldBe Some("GroupByKey(Exchange(Scan))")
    ColumnBinding.chooseCallsForTest should be > 0
    follows(lowered, Operator.GroupByKey, KernelChoice.GroupByKey)
  }

  it should "keep the accepted long and string group classes" in {
    keeps(
      TypedAggregate.group(longPairs),
      Operator.GroupByKey,
      KernelChoice.GroupByKey,
      "GroupByKey(Exchange(Scan))",
    )
    keeps(
      TypedAggregate.group(stringPairs),
      Operator.GroupByKey,
      KernelChoice.GroupByKey,
      "GroupByKey(Exchange(Scan))",
    )
  }

  it should "ask before refusing a column the group does not run" in {
    val rows = Seq[Partition[_]](Partition(Seq(1)))
    val column = PhysicalOp.Scan(PhysicalOp.Kind.Ints, rows)
    AggLower.group(column).shouldBeEmpty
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
    AggLower.group(child).shouldBeEmpty
    ColumnBinding.chooseCallsForTest should be > 0
    ColumnBinding.asked(child, Operator.GroupByKey).shouldBeEmpty
  }

  "distinct" should "ask the binder for an accepted int column" in {
    val lowered = ColumnarPlanner.lower(TypedDistinct.plan[Int](ints))
    lowered.map(_.shape) shouldBe Some("Dedupe(Exchange(Scan))")
    ColumnBinding.chooseCallsForTest should be > 0
    follows(lowered, Operator.Distinct, KernelChoice.Dedupe)
  }

  it should "keep an accepted string distinct" in {
    keeps(
      TypedDistinct.plan[String](strings),
      Operator.Distinct,
      KernelChoice.Dedupe,
      "Dedupe(Exchange(Scan))",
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
    val keys = ColumnarPlanner.lower(TypedKeyValue.keys(intPairs))
    keys.map(_.shape) shouldBe Some("Key(Scan)")
    ColumnBinding.chooseCallsForTest should be > 0
    follows(keys, Operator.Keys, KernelChoice.Column)

    ColumnBinding.resetChooseCallsForTest()
    val values = ColumnarPlanner.lower(TypedKeyValue.values(intPairs))
    values.map(_.shape) shouldBe Some("Value(Scan)")
    ColumnBinding.chooseCallsForTest should be > 0
    follows(values, Operator.Values, KernelChoice.Column)
  }

  it should "refuse keys of Kind.Pairs when the binder does not tag a column" in {
    val child =
      PhysicalOp.MapKey(
        PhysicalOp.Project(PhysicalOp.Scan(PhysicalOp.Kind.Triples, Seq.empty), (row: Int) => row),
        identity[Int],
      )
    child.kind shouldBe PhysicalOp.Kind.Pairs
    ColumnBinding.resetChooseCallsForTest()
    KeyValueLowering.project(intPairs, 0, _ => Some(child)).shouldBeEmpty
    ColumnBinding.chooseCallsForTest should be > 0
    ColumnBinding.asked(child, Operator.Keys).shouldBeEmpty
  }

  it should "keep keys of groupByKey on the count witness" in {
    val lowered =
      ColumnarPlanner.lower(TypedKeyValue.keys(TypedAggregate.group(intPairs)))
    lowered.map(_.shape) shouldBe Some("Key(CountByKey(Exchange(Scan)))")
    ColumnBinding.chooseCallsForTest should be > 0
    follows(lowered, Operator.Keys, KernelChoice.Column)
    keeps(
      TypedKeyValue.keys(TypedAggregate.group(longPairs)),
      Operator.Keys,
      KernelChoice.Column,
      "Key(CountByKey(Exchange(Scan)))",
    )
    keeps(
      TypedKeyValue.keys(TypedAggregate.group(stringPairs)),
      Operator.Keys,
      KernelChoice.Column,
      "Key(CountByKey(Exchange(Scan)))",
    )
  }

  it should "keep accepted long, string, and mapIntKey projections" in {
    keeps(TypedKeyValue.keys(longPairs), Operator.Keys, KernelChoice.Column, "Key(Scan)")
    keeps(TypedKeyValue.values(longPairs), Operator.Values, KernelChoice.Column, "Value(Scan)")
    keeps(TypedKeyValue.keys(stringPairs), Operator.Keys, KernelChoice.Column, "Key(Scan)")
    keeps(TypedKeyValue.values(stringPairs), Operator.Values, KernelChoice.Column, "Value(Scan)")
    keeps(TypedKeyValue.keys(mapIntKey), Operator.Keys, KernelChoice.Column, "Key(MapKey(Scan))")
    keeps(
      TypedKeyValue.values(mapIntKey),
      Operator.Values,
      KernelChoice.Column,
      "Value(MapKey(Scan))",
    )
    val slotted = Plan.FilterKeysOp(mapIntKey, (key: Int) => key > 0)
    keeps(
      TypedKeyValue.keys(slotted),
      Operator.Keys,
      KernelChoice.Column,
      "Key(FilterKey(MapKey(Scan)))",
    )
    keeps(
      TypedKeyValue.values(slotted),
      Operator.Values,
      KernelChoice.Column,
      "Value(FilterKey(MapKey(Scan)))",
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
    ColumnBinding.chooseCallsForTest should be > 0
    ColumnarPlanner
      .lower(TypedKeyValue.values(TypedAggregate.group(intPairs)))
      .shouldBeEmpty
  }

  private def keeps(
      plan: Plan[_],
      operator: Operator,
      tag: KernelChoice,
      shape: String,
  ): Unit =
    val lowered = ColumnarPlanner.lower(plan)
    follows(lowered, operator, tag)
    lowered.map(_.shape) shouldBe Some(shape)

  /**
   * The class is the tag [[ColumnBinding.choose]] returns for the child that was asked. `keys` of
   * `groupByKey` asks the exchange under the count, not the count node.
   */
  private def follows(
      lowered: Option[PhysicalOp],
      operator: Operator,
      tag: KernelChoice,
  ): Unit =
    val op = lowered.getOrElse(fail(s"expected ${tag.tag}"))
    opClass(Some(op), tag.tag) shouldBe tag.tag
    ColumnBinding.asked(askedChild(op), operator) shouldBe Some(tag)

  private def askedChild(op: PhysicalOp): PhysicalOp = op match
    case PhysicalOp.Agg(child, AggForm.GroupByKey, _) => child
    case PhysicalOp.Dedupe(child) => child
    case PhysicalOp.Column(PhysicalOp.Agg(child, AggForm.CountByKey, _), _) => child
    case PhysicalOp.Column(child, _) => child
    case other => fail(s"no asked child in ${other.shape}")

  private def opClass(lowered: Option[PhysicalOp], expected: String): String =
    lowered match
      case Some(PhysicalOp.Agg(_, AggForm.GroupByKey, _)) => "GroupByKey"
      case Some(_: PhysicalOp.Dedupe) => "Dedupe"
      case Some(_: PhysicalOp.Column) => "Column"
      case Some(PhysicalOp.Agg(_, AggForm.GroupedDecode, _)) => "GroupedDecode"
      case other => fail(s"expected $expected, got $other")
