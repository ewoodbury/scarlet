package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Measure, Partition}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Local pre-aggregation must give the groups that folding every row at once gives, whether the
 * keys repeat enough to fold locally or the rows scatter first.
 */
final class TestLocalGroup extends AnyFlatSpec with Matchers:

  private val width = 4

  private def query = QueryContext.of(
    EngineConfig(defaultPartitions = width, threadPoolSize = width),
    ScarletRuntime.get,
    QueryOptions.default,
  )

  private val fields = Vector(
    ColumnField("flag", ColumnKind.Utf8),
    ColumnField("status", ColumnKind.Utf8),
    ColumnField("id", ColumnKind.Int64),
    ColumnField("i", ColumnKind.Int32),
    ColumnField("l", ColumnKind.Int64),
    ColumnField("d", ColumnKind.Decimal(12, 2)),
    ColumnField("t", ColumnKind.Utf8),
    ColumnField("f", ColumnKind.Float64),
  )

  private val measures: Vector[Measure] =
    Vector(3, 4, 5).flatMap(at =>
      Vector(Measure.Sum(at), Measure.Present(at), Measure.Min(at), Measure.Max(at)),
    ) ++ Vector(Measure.Min(6), Measure.Max(6), Measure.Present(6))

  private val random = new scala.util.Random(11)

  private def maybe(cell: => Cell): Cell = if random.nextInt(6) == 0 then Cell.Null else cell

  /** `flags` distinct first keys, so one value of the first key can hold most groups. */
  private def table(rows: Int, flags: Int, ids: Int): Vector[Row] =
    Vector.fill(rows) {
      Row(
        fields,
        Vector(
          maybe(Cell.Utf8(s"f${random.nextInt(flags)}")),
          maybe(Cell.Utf8(s"s${random.nextInt(2)}")),
          maybe(Cell.Int64(random.nextInt(ids).toLong)),
          maybe(Cell.Int32(random.nextInt(1000) - 500)),
          maybe(Cell.Int64(random.nextLong(1000000L) - 500000L)),
          maybe(Cell.Decimal(12, 2, random.nextLong(1000000L) - 500000L)),
          maybe(Cell.Utf8(s"t${random.nextInt(50)}")),
          maybe(Cell.Float64(random.nextInt(100).toDouble / 3)),
        ),
      )
    }

  private def batches(rows: Vector[Row], size: Int): Vector[ColumnBatch] =
    rows.grouped(size).map(run => WideBatch.encode(WidePack.toColumns(run, fields))).toVector

  private def decoded(table: (Vector[ColumnField], ColumnBatch)): Vector[String] =
    WideBatch.decode(table._2, table._1).map(_.cells.mkString("|"))

  private def grouped(input: Vector[ColumnBatch], keys: Vector[Int], list: Vector[Measure]) =
    val parts = Seq(Partition(input.map(WideColumnExchange.ColumnSlice(fields, _))))
    ColumnGroup
      .list(parts, keys, list, query)
      .flatMap(_.data)
      .flatMap(slice => decoded((slice.fields, slice.batch)))
      .toVector
      .sorted

  /** Every row folded at once, without the rows an exchange on the first key drops. */
  private def reference(rows: Vector[Row], keys: Vector[Int], list: Vector[Measure]) =
    val kept = rows.filter(row => keys.headOption.flatMap(row.cells.lift).forall(_ != Cell.Null))
    val input = Seq(WideBatch.encode(WidePack.toColumns(kept, fields)))
    decoded(
      WideGroup
        .listed(input, fields, keys, list)
        .getOrElse(WideGroupList.aggregate(input, fields, keys, list)),
    ).sorted

  private def local(input: Vector[ColumnBatch], keys: Vector[Int], list: Vector[Measure]) =
    LocalGroup.partials(input, fields, keys, list, query) { (run, runFields) =>
      WideGroup
        .listed(run, runFields, keys, list)
        .getOrElse(WideGroupList.aggregate(run, runFields, keys, list))
    }

  private def check(
      rows: Vector[Row],
      keys: Vector[Int],
      list: Vector[Measure],
      staysLocal: Boolean,
  ) =
    val input = batches(rows, 700)
    local(input, keys, list).isDefined shouldBe staysLocal
    grouped(input, keys, list) shouldBe reference(rows, keys, list)

  "LocalGroup" should "fold few groups locally and match a single fold" in {
    val rows = table(5000, 3, 5)
    check(rows, Vector(0, 1), measures, staysLocal = true)
    check(rows, Vector(2), measures, staysLocal = true)
    check(rows, Vector(3), Vector(Measure.Sum(4)), staysLocal = false)
    check(rows, Vector(2, 0, 1), measures, staysLocal = true)
    check(rows, Vector(0, 1), Vector.empty, staysLocal = true)
  }

  it should "merge the partial tables of every worker into one group per key" in {
    val rows = table(5000, 3, 5)
    val partials = local(batches(rows, 700), Vector(0, 1), measures).getOrElse(fail("scattered"))
    partials.batches.size should be > 1
    partials.batches.map(_.length).sum should be > 12
    decoded(partials.finish(partials.batches)).sorted.filterNot(_.startsWith("Null")) shouldBe
      reference(rows, Vector(0, 1), measures)
  }

  it should "scatter when the keys barely repeat" in {
    val rows = table(5000, 3, 100000)
    check(rows, Vector(2), measures, staysLocal = false)
    check(rows, Vector(0, 2), measures, staysLocal = false)
  }

  it should "slice one large batch across workers" in {
    val rows = table(4000, 2, 3)
    val input = batches(rows, rows.size)
    local(input, Vector(2), measures).map(_.batches.size) shouldBe Some(width)
    grouped(input, Vector(2), measures) shouldBe reference(rows, Vector(2), measures)
  }

  it should "leave float measures and distinct counts to the exchange" in {
    val input = batches(table(2000, 2, 3), 500)
    local(input, Vector(2), Vector(Measure.Sum(7))).isDefined shouldBe false
    local(input, Vector(2), Vector(Measure.Distinct(3))).isDefined shouldBe false
  }

  it should "handle empty, single-row, and all-null inputs" in {
    val none = Vector(ColumnSlices.empty(fields))
    grouped(none, Vector(0, 1), measures) shouldBe empty
    local(none, Vector(0, 1), measures).isDefined shouldBe false
    val one = table(1, 1, 1)
    check(one, Vector(0, 1), measures, staysLocal = false)
    val nulls = Vector.fill(100)(
      Row(fields, Vector(Cell.Utf8("a"), Cell.Utf8("b")) ++ Vector.fill(6)(Cell.Null)),
    )
    check(nulls, Vector(0, 1), measures, staysLocal = true)
    check(nulls, Vector(2), measures, staysLocal = true)
  }

  it should "merge the count, sum, min, and max bundle of the one- and two-key kernel" in {
    val rows = table(5000, 3, 5)
    val kept = rows.filter(_.cells.headOption.forall(_ != Cell.Null))
    val input = Seq(WideBatch.encode(WidePack.toColumns(kept, fields)))
    for measure <- Vector(3, 4, 6) do
      val parts =
        Seq(Partition(batches(rows, 700).map(WideColumnExchange.ColumnSlice(fields, _))))
      val got = ColumnGroup
        .classic(parts, 0, measure, Some(1), None, None, query)
        .flatMap(_.data)
        .flatMap(slice => decoded((slice.fields, slice.batch)))
      got.sorted shouldBe
        decoded(WideGroup.aggregate(input, fields, 0, measure, Some(1))).sorted
  }

  it should "spread many groups under one first key over the buckets" in {
    val rows = table(4000, 1, 100000)
    val keys = Vector(0, 2)
    val split = HashExchange.partitionAllKeys(batches(rows, 1000), keys, width, width, false)
    split.count(_.length > 500) shouldBe width
    check(rows, keys, measures, staysLocal = false)
  }

  it should "split several keys on a first key that spreads on its own" in {
    val rows = table(5000, 3, 100000)
    val input = batches(rows, 700)
    LocalGroup.spreads(input, 2, width) shouldBe true
    LocalGroup.spreads(input, 0, width) shouldBe false
    check(rows, Vector(2, 0), measures, staysLocal = false)
  }
