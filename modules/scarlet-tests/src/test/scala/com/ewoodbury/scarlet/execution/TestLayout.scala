package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.LogicalType
import com.ewoodbury.scarlet.core.{AggKind, Partition}
import com.ewoodbury.scarlet.execution.schema.*

/**
 * [[Layout.known]] for constructed nodes. This does not call [[ColumnarPlanner.lower]].
 * [[PhysicalOp.schema]] stays the admission schema.
 */
class TestLayout extends AnyFlatSpec with Matchers:

  private val add: (Int, Int) => Int = _ + _

  private val empty: Seq[Partition[_]] = Seq.empty

  private def scan(kind: PhysicalOp.Kind): PhysicalOp = PhysicalOp.Scan(kind, empty)

  private val ints: PhysicalOp = scan(PhysicalOp.Kind.Ints)
  private val longs: PhysicalOp = scan(PhysicalOp.Kind.Longs)
  private val floats: PhysicalOp = scan(PhysicalOp.Kind.Floats)
  private val bools: PhysicalOp = scan(PhysicalOp.Kind.Bools)
  private val strings: PhysicalOp = scan(PhysicalOp.Kind.Strings)
  private val pairs: PhysicalOp = scan(PhysicalOp.Kind.Pairs)
  private val longPairs: PhysicalOp = scan(PhysicalOp.Kind.LongPairs)
  private val stringPairs: PhysicalOp = scan(PhysicalOp.Kind.StringPairs)
  private val triples: PhysicalOp = scan(PhysicalOp.Kind.Triples)

  "Layout.known" should "report a scan from its kind" in {
    Layout.known(ints) shouldBe columns(LogicalType.Int32)
    Layout.known(longs) shouldBe columns(LogicalType.Int64)
    Layout.known(floats) shouldBe columns(LogicalType.Float64)
    Layout.known(bools) shouldBe columns(LogicalType.Bool)
    Layout.known(strings) shouldBe columns(LogicalType.Utf8Dict)
    Layout.known(pairs) shouldBe columns(LogicalType.Int32, LogicalType.Int32)
    Layout.known(longPairs) shouldBe columns(LogicalType.Int64, LogicalType.Int64)
    Layout.known(stringPairs) shouldBe columns(LogicalType.Utf8Dict, LogicalType.Int32)
  }

  it should "copy a filter and an exchange, and report kind elsewhere" in {
    val projected = PhysicalOp.Project(triples, (row: Int) => row)
    val tripleColumns = columns(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32)
    Layout.known(
      PhysicalOp.Filter(projected, PhysicalOp.Slot.Key, (_: Any) => true),
    ) shouldBe Layout.AssumedIntLong
    Layout.known(PhysicalOp.Exchange(projected)) shouldBe Layout.AssumedIntLong
    Layout.known(
      PhysicalOp.Pipeline(
        projected,
        List.fill(2)(ColumnarPlanner.ElementStep.Filter((_: Any) => true)),
      ),
    ) shouldBe tripleColumns
    Layout.known(PhysicalOp.Union(projected, longs)) shouldBe tripleColumns
    Layout.known(PhysicalOp.Union(longs, ints)) shouldBe Layout.known(longs)
    Layout.known(PhysicalOp.Dedupe(PhysicalOp.Exchange(projected))) shouldBe tripleColumns
    Layout.known(PhysicalOp.Dedupe(PhysicalOp.Exchange(strings))) shouldBe Layout.known(strings)
  }

  it should "assume int-long for a triple project and keep schema unchanged" in {
    val projected = PhysicalOp.Project(triples, (row: Int) => row)
    Layout.known(projected) shouldBe Layout.AssumedIntLong
    projected.schema shouldBe PhysicalSchema.IntLong
    Layout.known(PhysicalOp.Project(pairs, (row: Int) => row)) shouldBe Layout.known(pairs)
    PhysicalOp.Project(pairs, (row: Int) => row).schema shouldBe PhysicalSchema.ofKind(
      PhysicalOp.Kind.Pairs,
    )
  }

  it should "rewrite a map key to int and copy the value" in {
    Layout.known(PhysicalOp.MapKey(pairs, identity[Int])) shouldBe columns(
      LogicalType.Int32,
      LogicalType.Int32,
    )
    val projected =
      PhysicalOp.MapKey(PhysicalOp.Project(triples, (row: Int) => row), identity[Int])
    Layout.known(projected) shouldBe columns(LogicalType.Int32, LogicalType.Int64)
  }

  it should "copy the kind a map value already reports" in {
    Layout.known(PhysicalOp.MapValue(pairs, identity[Int])) shouldBe columns(
      LogicalType.Int32,
      LogicalType.Int32,
    )
    Layout.known(PhysicalOp.MapValue(longPairs, identity[Int])) shouldBe
      columns(LogicalType.Int64, LogicalType.Int64)
    Layout.known(PhysicalOp.MapValue(stringPairs, identity[Int])) shouldBe
      columns(LogicalType.Utf8Dict, LogicalType.Int32)
  }

  it should "name both columns of an int value widened to long" in {
    val widened = PhysicalOp.IntLongMapValue(pairs, (v: Int) => v.toLong)
    widened.schema shouldBe PhysicalSchema.IntLong
    widened.kind shouldBe PhysicalOp.Kind.Pairs
    Layout.known(widened) match
      case Output.IntLongPairs(Vector(key, value)) =>
        key.columnType shouldBe ColumnType.Int32
        value.columnType shouldBe ColumnType.Int64
        key.nullPolicy shouldBe NullPolicy.Nullable
        value.nullPolicy shouldBe NullPolicy.Nullable
      case other => fail(s"expected int-long pairs, got $other")
    Layout.known(widened) should not be Layout.AssumedIntLong
    Layout.known(widened) should not be Layout.ProbeSum
    Layout.known(PhysicalOp.Project(triples, (row: Int) => row)) shouldBe Layout.AssumedIntLong
  }

  it should "project one column" in {
    Layout.known(PhysicalOp.Column(stringPairs, 0)) shouldBe columns(LogicalType.Utf8Dict)
    Layout.known(PhysicalOp.Column(stringPairs, 1)) shouldBe columns(LogicalType.Int32)
    Layout.known(PhysicalOp.Column(longPairs, 0)) shouldBe columns(LogicalType.Int64)
  }

  it should "report aggregates and sorts from their kind" in {
    val summed = PhysicalOp.Agg(
      PhysicalOp.Project(triples, (row: Int) => row),
      AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntLongSum),
      AggKind.ReduceByKey(add),
    )
    Layout.known(summed) shouldBe columns(LogicalType.Int32, LogicalType.Int32)
    summed.schema shouldBe PhysicalSchema.IntLong
    Layout.known(
      PhysicalOp.Agg(
        PhysicalOp.Exchange(pairs),
        AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntHash),
        AggKind.ReduceByKey(add),
      ),
    ) shouldBe
      columns(LogicalType.Int32, LogicalType.Int32)
    Layout.known(
      PhysicalOp.Agg(
        PhysicalOp.Exchange(longPairs),
        AggForm.LongHashAggregate,
        AggKind.ReduceByKey(add),
      ),
    ) shouldBe
      columns(LogicalType.Int64, LogicalType.Int64)
    Layout.known(
      PhysicalOp.Agg(
        PhysicalOp.Exchange(stringPairs),
        AggForm.StringHashAggregate,
        AggKind.ReduceByKey(add),
      ),
    ) shouldBe
      columns(LogicalType.Utf8Dict, LogicalType.Int32)
    Layout.known(
      PhysicalOp.Agg(PhysicalOp.Exchange(pairs), AggForm.CountSum, AggKind.CountSumInt),
    ) shouldBe
      columns(LogicalType.Int32, LogicalType.Int64, LogicalType.Int64)
    Layout.known(
      PhysicalOp.Agg(PhysicalOp.Exchange(pairs), AggForm.CountByKey, AggKind.CountByKey),
    ) shouldBe
      columns(LogicalType.Int32, LogicalType.Int32)
    Layout.known(
      PhysicalOp.Agg(PhysicalOp.Exchange(longPairs), AggForm.CountByKey, AggKind.CountByKey),
    ) shouldBe
      columns(LogicalType.Int64, LogicalType.Int32)
    Layout.known(
      PhysicalOp.Agg(PhysicalOp.Exchange(stringPairs), AggForm.CountByKey, AggKind.CountByKey),
    ) shouldBe
      columns(LogicalType.Utf8Dict, LogicalType.Int32)
    Layout.known(
      PhysicalOp.Agg(
        PhysicalOp.Project(triples, (row: Int) => row),
        AggForm.CountByKey,
        AggKind.CountByKey,
      ),
    ) shouldBe
      columns(LogicalType.Int32, LogicalType.Int32)
    val join = PhysicalOp.TypedJoin(
      PhysicalOp.Exchange(pairs),
      PhysicalOp.Exchange(pairs),
      KernelChoice.HashJoin,
      None,
      None,
    )
    Layout.known(PhysicalOp.Agg(join, AggForm.CountByKey, AggKind.CountByKey)) shouldBe columns(
      LogicalType.Int32,
      LogicalType.Int32,
    )
    val probe = PhysicalOp.JoinProbeSum(pairs, pairs, PhysicalOp.ProbeMeasure.Left)
    Layout.known(probe) shouldBe Layout.ProbeSum
    Layout.known(PhysicalOp.JoinProbeSum(pairs, pairs, PhysicalOp.ProbeMeasure.Right)) shouldBe
      Layout.ProbeSum
    Layout.ProbeSum should not be Layout.AssumedIntLong
    probe.schema shouldBe PhysicalSchema.IntLong
    Layout.known(PhysicalOp.Sort(pairs, SortForm.SortByIntKey)) shouldBe
      columns(LogicalType.Int32, LogicalType.Int32)
    Layout.known(PhysicalOp.Sort(pairs, SortForm.SortByIntValueDesc)) shouldBe
      columns(LogicalType.Int32, LogicalType.Int32)
    Layout.known(PhysicalOp.Sort(longPairs, SortForm.SortByLongKey)) shouldBe
      columns(LogicalType.Int64, LogicalType.Int64)
    Layout.known(PhysicalOp.Sort(stringPairs, SortForm.SortByStringKey)) shouldBe
      columns(LogicalType.Utf8Dict, LogicalType.Int32)
    val grouped =
      PhysicalOp.Agg(PhysicalOp.Exchange(pairs), AggForm.GroupByKey, AggKind.GroupByKey)
    Layout.known(grouped) shouldBe Layout.Grouped
    Layout.Grouped shouldBe Output.Opaque("grouped values")
    Layout.known(grouped) should not be Layout.known(pairs)
    val longGrouped =
      PhysicalOp.Agg(PhysicalOp.Exchange(longPairs), AggForm.GroupByKey, AggKind.GroupByKey)
    Layout.known(longGrouped) shouldBe Layout.Grouped
    Layout.known(longGrouped) should not be Layout.known(longPairs)
    val stringGrouped =
      PhysicalOp.Agg(PhysicalOp.Exchange(stringPairs), AggForm.GroupByKey, AggKind.GroupByKey)
    Layout.known(stringGrouped) shouldBe Layout.Grouped
    Layout.known(stringGrouped) should not be Layout.known(stringPairs)
  }

  it should "treat grouped decode as opaque" in {
    val grouped =
      PhysicalOp.Agg(PhysicalOp.Exchange(pairs), AggForm.GroupByKey, AggKind.GroupByKey)
    Layout.known(
      PhysicalOp.Agg(grouped, AggForm.GroupedDecode, AggKind.GroupByKey),
    ) shouldBe Layout.Grouped
  }

  it should "mark the missing side of an outer join absent" in {
    val exchanged = PhysicalOp.Exchange(pairs)
    val longExchanged = PhysicalOp.Exchange(longPairs)
    val stringExchanged = PhysicalOp.Exchange(stringPairs)
    val build = PhysicalOp.BuildSide.Right

    Layout.known(
      PhysicalOp.TypedJoin(exchanged, exchanged, KernelChoice.HashJoin, None, None),
    ) shouldBe intInner
    Layout.known(
      PhysicalOp.TypedJoin(exchanged, exchanged, KernelChoice.SortMergeJoin, None, None),
    ) shouldBe intInner
    Layout.known(
      PhysicalOp.TypedJoin(pairs, pairs, KernelChoice.BroadcastJoin, Some(build), None),
    ) shouldBe intInner
    Layout.known(
      PhysicalOp.TypedJoin(exchanged, exchanged, KernelChoice.HashLeftOuter, None, None),
    ) shouldBe intLeft
    Layout.known(
      PhysicalOp.TypedJoin(exchanged, exchanged, KernelChoice.SortMergeLeftOuter, None, None),
    ) shouldBe intLeft
    Layout.known(
      PhysicalOp.TypedJoin(pairs, pairs, KernelChoice.BroadcastLeftOuter, None, None),
    ) shouldBe intLeft
    Layout.known(
      PhysicalOp.TypedJoin(exchanged, exchanged, KernelChoice.HashRightOuter, None, None),
    ) shouldBe intRight
    Layout.known(
      PhysicalOp.TypedJoin(exchanged, exchanged, KernelChoice.SortMergeRightOuter, None, None),
    ) shouldBe intRight
    Layout.known(
      PhysicalOp.TypedJoin(pairs, pairs, KernelChoice.BroadcastRightOuter, None, None),
    ) shouldBe intRight
    Layout.known(
      PhysicalOp.TypedJoin(exchanged, exchanged, KernelChoice.HashFullOuter, None, None),
    ) shouldBe intFull
    Layout.known(
      PhysicalOp.TypedJoin(exchanged, exchanged, KernelChoice.SortMergeFullOuter, None, None),
    ) shouldBe intFull
    Layout.known(
      PhysicalOp.TypedJoin(pairs, pairs, KernelChoice.BroadcastFullOuter, None, None),
    ) shouldBe intFull

    Layout.known(
      PhysicalOp.TypedJoin(longExchanged, longExchanged, KernelChoice.LongHashJoin, None, None),
    ) shouldBe longInner
    Layout.known(
      PhysicalOp.TypedJoin(longPairs, longPairs, KernelChoice.LongBroadcastJoin, Some(build), None),
    ) shouldBe longInner
    Layout.known(
      PhysicalOp.TypedJoin(
        longExchanged,
        longExchanged,
        KernelChoice.LongSortMergeJoin,
        None,
        None,
      ),
    ) shouldBe longInner
    Layout.known(
      PhysicalOp.TypedJoin(
        longExchanged,
        longExchanged,
        KernelChoice.LongHashLeftOuter,
        None,
        None,
      ),
    ) shouldBe longLeft
    Layout.known(
      PhysicalOp.TypedJoin(longPairs, longPairs, KernelChoice.LongBroadcastLeftOuter, None, None),
    ) shouldBe longLeft
    Layout.known(
      PhysicalOp.TypedJoin(
        longExchanged,
        longExchanged,
        KernelChoice.LongSortMergeLeftOuter,
        None,
        None,
      ),
    ) shouldBe longLeft
    Layout.known(
      PhysicalOp.TypedJoin(
        longExchanged,
        longExchanged,
        KernelChoice.LongHashRightOuter,
        None,
        None,
      ),
    ) shouldBe longRight
    Layout.known(
      PhysicalOp.TypedJoin(longPairs, longPairs, KernelChoice.LongBroadcastRightOuter, None, None),
    ) shouldBe longRight
    Layout.known(
      PhysicalOp.TypedJoin(
        longExchanged,
        longExchanged,
        KernelChoice.LongSortMergeRightOuter,
        None,
        None,
      ),
    ) shouldBe
      longRight
    Layout.known(
      PhysicalOp.TypedJoin(
        longExchanged,
        longExchanged,
        KernelChoice.LongHashFullOuter,
        None,
        None,
      ),
    ) shouldBe longFull
    Layout.known(
      PhysicalOp.TypedJoin(longPairs, longPairs, KernelChoice.LongBroadcastFullOuter, None, None),
    ) shouldBe longFull
    Layout.known(
      PhysicalOp.TypedJoin(
        longExchanged,
        longExchanged,
        KernelChoice.LongSortMergeFullOuter,
        None,
        None,
      ),
    ) shouldBe longFull

    Layout.known(
      PhysicalOp.TypedJoin(
        stringExchanged,
        stringExchanged,
        KernelChoice.StringHashJoin,
        None,
        None,
      ),
    ) shouldBe stringInner
    Layout.known(
      PhysicalOp.TypedJoin(
        stringPairs,
        stringPairs,
        KernelChoice.StringBroadcastJoin,
        Some(build),
        None,
      ),
    ) shouldBe
      stringInner
    Layout.known(
      PhysicalOp.TypedJoin(
        stringExchanged,
        stringExchanged,
        KernelChoice.StringSortMergeJoin,
        None,
        None,
      ),
    ) shouldBe
      stringInner
    Layout.known(
      PhysicalOp.TypedJoin(
        stringExchanged,
        stringExchanged,
        KernelChoice.StringHashLeftOuter,
        None,
        None,
      ),
    ) shouldBe
      stringLeft
    Layout.known(
      PhysicalOp.TypedJoin(
        stringPairs,
        stringPairs,
        KernelChoice.StringBroadcastLeftOuter,
        None,
        None,
      ),
    ) shouldBe stringLeft
    Layout.known(
      PhysicalOp.TypedJoin(
        stringExchanged,
        stringExchanged,
        KernelChoice.StringSortMergeLeftOuter,
        None,
        None,
      ),
    ) shouldBe
      stringLeft
    Layout.known(
      PhysicalOp.TypedJoin(
        stringExchanged,
        stringExchanged,
        KernelChoice.StringHashRightOuter,
        None,
        None,
      ),
    ) shouldBe
      stringRight
    Layout.known(
      PhysicalOp.TypedJoin(
        stringPairs,
        stringPairs,
        KernelChoice.StringBroadcastRightOuter,
        None,
        None,
      ),
    ) shouldBe
      stringRight
    Layout.known(
      PhysicalOp.TypedJoin(
        stringExchanged,
        stringExchanged,
        KernelChoice.StringSortMergeRightOuter,
        None,
        None,
      ),
    ) shouldBe
      stringRight
    Layout.known(
      PhysicalOp.TypedJoin(
        stringExchanged,
        stringExchanged,
        KernelChoice.StringHashFullOuter,
        None,
        None,
      ),
    ) shouldBe
      stringFull
    Layout.known(
      PhysicalOp.TypedJoin(
        stringPairs,
        stringPairs,
        KernelChoice.StringBroadcastFullOuter,
        None,
        None,
      ),
    ) shouldBe stringFull
    Layout.known(
      PhysicalOp.TypedJoin(
        stringExchanged,
        stringExchanged,
        KernelChoice.StringSortMergeFullOuter,
        None,
        None,
      ),
    ) shouldBe
      stringFull
  }

  private def columns(types: LogicalType*): Output =
    Output.Columns(types.toVector.map(column))

  private def column(tpe: LogicalType): ColumnLayout =
    val typed = tpe match
      case LogicalType.Int32 => ColumnType.Int32
      case LogicalType.Int64 => ColumnType.Int64
      case LogicalType.Float64 => ColumnType.Float64
      case LogicalType.Bool => ColumnType.Bool
      case LogicalType.Utf8Dict => ColumnType.Utf8Dict
      case LogicalType.Float32 => ColumnType.Float32
      case LogicalType.Decimal(_, _) =>
        throw new IllegalArgumentException("decimal is not a physical column")
    ColumnLayout(typed, NullPolicy.Nullable)

  private def absent(column: ColumnLayout): ColumnLayout =
    column.copy(nullPolicy = NullPolicy.Absence)

  private enum Side:
    case Inner, Left, Right, Full

  private def join(
      key: LogicalType,
      left: LogicalType,
      right: LogicalType,
      side: Side,
  ): Output =
    val keyCol = column(key)
    val leftCol = column(left)
    val rightCol = column(right)
    val marked = side match
      case Side.Inner => Vector(keyCol, leftCol, rightCol)
      case Side.Left => Vector(keyCol, leftCol, absent(rightCol))
      case Side.Right => Vector(keyCol, absent(leftCol), rightCol)
      case Side.Full => Vector(keyCol, absent(leftCol), absent(rightCol))
    Output.Columns(marked)

  private val intInner: Output =
    join(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32, Side.Inner)
  private val intLeft: Output =
    join(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32, Side.Left)
  private val intRight: Output =
    join(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32, Side.Right)
  private val intFull: Output =
    join(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32, Side.Full)
  private val longInner: Output =
    join(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64, Side.Inner)
  private val longLeft: Output =
    join(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64, Side.Left)
  private val longRight: Output =
    join(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64, Side.Right)
  private val longFull: Output =
    join(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64, Side.Full)
  private val stringInner: Output =
    join(LogicalType.Utf8Dict, LogicalType.Int32, LogicalType.Int32, Side.Inner)
  private val stringLeft: Output =
    join(LogicalType.Utf8Dict, LogicalType.Int32, LogicalType.Int32, Side.Left)
  private val stringRight: Output =
    join(LogicalType.Utf8Dict, LogicalType.Int32, LogicalType.Int32, Side.Right)
  private val stringFull: Output =
    join(LogicalType.Utf8Dict, LogicalType.Int32, LogicalType.Int32, Side.Full)
