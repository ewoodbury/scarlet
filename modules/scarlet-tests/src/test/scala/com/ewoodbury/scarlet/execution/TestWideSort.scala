package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Rel, SortKey, WideInput, WideRel}

/**
 * Global sort of one or more int, long, double, decimal, or string columns. A null orders after
 * every present value, in both directions, and stays null.
 */
class TestWideSort
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycleNoClear:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultPartitions = 2,
        spillEnabled = false,
      ),
    )

  "a null key" should "order after every present value and stay null" in {
    val planned = numbers.sortColumn(0, descending = false)
    PhysicalPlanner.lower(planned.plan).map(_.shape) shouldBe Some("WideSort(Scan)")
    both(planned) shouldBe List(
      Vector(Cell.Int32(-1), Cell.Int32(2)),
      Vector(Cell.Int32(0), Cell.Int32(3)),
      Vector(Cell.Int32(2), Cell.Int32(1)),
      Vector(Cell.Null, Cell.Int32(0)),
    )
  }

  "a descending null key" should "keep nulls last" in {
    both(numbers.sortColumn(0, descending = true)) shouldBe List(
      Vector(Cell.Int32(2), Cell.Int32(1)),
      Vector(Cell.Int32(0), Cell.Int32(3)),
      Vector(Cell.Int32(-1), Cell.Int32(2)),
      Vector(Cell.Null, Cell.Int32(0)),
    )
  }

  "two null keys" should "keep input order after the present values" in {
    val rows = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("n", Array(1, -1, 2, 2), Array(false, true, false, true)),
        WideInput.ints("id", Array(0, 1, 2, 3)),
      ),
      1,
    )
    both(rows.sortColumn(0, descending = false)) shouldBe List(
      Vector(Cell.Int32(-1), Cell.Int32(1)),
      Vector(Cell.Int32(2), Cell.Int32(3)),
      Vector(Cell.Null, Cell.Int32(0)),
      Vector(Cell.Null, Cell.Int32(2)),
    )
    both(rows.sortColumn(0, descending = true)) shouldBe List(
      Vector(Cell.Int32(2), Cell.Int32(3)),
      Vector(Cell.Int32(-1), Cell.Int32(1)),
      Vector(Cell.Null, Cell.Int32(0)),
      Vector(Cell.Null, Cell.Int32(2)),
    )
  }

  "equal keys" should "keep input order when the sort descends" in {
    val rows = ties
    both(rows.sortColumn(0, descending = false)) shouldBe List(
      Vector(Cell.Int32(0), Cell.Int32(1)),
      Vector(Cell.Int32(0), Cell.Int32(3)),
      Vector(Cell.Int32(1), Cell.Int32(0)),
      Vector(Cell.Int32(1), Cell.Int32(2)),
    )
    both(rows.sortColumn(0, descending = true)) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(0)),
      Vector(Cell.Int32(1), Cell.Int32(2)),
      Vector(Cell.Int32(0), Cell.Int32(1)),
      Vector(Cell.Int32(0), Cell.Int32(3)),
    )
  }

  "uneven counts" should "sort by the count" in {
    val planned = counts.groupColumns(0, 1).sortColumn(1, descending = true)
    PhysicalPlanner.lower(planned.plan).map(_.shape) shouldBe Some("WideSort(WideGroup(Scan))")
    both(planned) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(3L), Cell.Int64(30L), Cell.Int32(10), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Int64(2L), Cell.Int64(8L), Cell.Int32(4), Cell.Int32(4)),
      Vector(Cell.Int32(3), Cell.Int64(1L), Cell.Int64(7L), Cell.Int32(7), Cell.Int32(7)),
    )
  }

  "a long limit" should "return every row" in {
    val planned = numbers.limitColumns(10)
    both(planned).length shouldBe 4
  }

  "a string column" should "order by the characters" in {
    val planned = DatasetPlans
      .ofColumns(Vector(WideInput.strings("s", Array("b", "a", "b"))), 1)
      .sortColumn(0, descending = false)
    PhysicalPlanner.lower(planned.plan).map(_.shape) shouldBe Some("WideSort(Scan)")
    both(planned) shouldBe List(
      Vector(Cell.Utf8("a")),
      Vector(Cell.Utf8("b")),
      Vector(Cell.Utf8("b")),
    )
  }

  "a descending string" should "keep the earlier tie" in {
    val planned = DatasetPlans
      .ofColumns(Vector(WideInput.strings("s", Array("b", "a", "b"))), 1)
      .sortColumn(0, descending = true)
    both(planned) shouldBe List(
      Vector(Cell.Utf8("b")),
      Vector(Cell.Utf8("b")),
      Vector(Cell.Utf8("a")),
    )
  }

  "a null string beside an empty string" should "follow the empty string" in {
    val rows = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableStrings("s", Array("", "a", "b"), Array(true, false, true)),
      ),
      1,
    )
    both(rows.sortColumn(0, descending = false)) shouldBe List(
      Vector(Cell.Utf8("")),
      Vector(Cell.Utf8("b")),
      Vector(Cell.Null),
    )
    both(rows.sortColumn(0, descending = true)) shouldBe List(
      Vector(Cell.Utf8("b")),
      Vector(Cell.Utf8("")),
      Vector(Cell.Null),
    )
  }

  "a null string" should "order after the present strings and stay null" in {
    val planned = DatasetPlans
      .ofColumns(
        Vector(
          WideInput.nullableStrings("s", Array("b", "a", "c"), Array(true, false, true)),
        ),
        1,
      )
      .sortColumn(0, descending = false)
    both(planned) shouldBe List(
      Vector(Cell.Utf8("b")),
      Vector(Cell.Utf8("c")),
      Vector(Cell.Null),
    )
  }

  "a second int key" should "break the tie and keep input order" in {
    val planned = DatasetPlans
      .ofColumns(
        Vector(
          WideInput.ints("n", Array(1, 0, 1, 0)),
          WideInput.ints("id", Array(2, 0, 1, 0)),
        ),
        2,
      )
      .sortColumn(0, descending = false, Some(1))
    PhysicalPlanner.lower(planned.plan).map(_.shape) shouldBe Some("WideSort(Scan)")
    both(planned) shouldBe List(
      Vector(Cell.Int32(0), Cell.Int32(0)),
      Vector(Cell.Int32(0), Cell.Int32(0)),
      Vector(Cell.Int32(1), Cell.Int32(1)),
      Vector(Cell.Int32(1), Cell.Int32(2)),
    )
  }

  "a descending first key" should "leave the second key ascending" in {
    val planned = DatasetPlans
      .ofColumns(
        Vector(
          WideInput.ints("n", Array(1, 0, 1, 0)),
          WideInput.ints("id", Array(2, 0, 1, 3)),
        ),
        2,
      )
      .sortColumn(0, descending = true, Some(1))
    both(planned) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(1)),
      Vector(Cell.Int32(1), Cell.Int32(2)),
      Vector(Cell.Int32(0), Cell.Int32(0)),
      Vector(Cell.Int32(0), Cell.Int32(3)),
    )
  }

  "a long and a string" should "order the string inside one time" in {
    val planned = DatasetPlans
      .ofColumns(
        Vector(
          WideInput.longs("t", Array(2L, 1L, 1L, 2L)),
          WideInput.strings("s", Array("b", "b", "a", "a")),
        ),
        2,
      )
      .sortColumn(0, descending = false, Some(1))
    both(planned) shouldBe List(
      Vector(Cell.Int64(1L), Cell.Utf8("a")),
      Vector(Cell.Int64(1L), Cell.Utf8("b")),
      Vector(Cell.Int64(2L), Cell.Utf8("a")),
      Vector(Cell.Int64(2L), Cell.Utf8("b")),
    )
  }

  "a null time and a null phrase" should "order after the present keys and stay" in {
    val planned = DatasetPlans
      .ofColumns(
        Vector(
          WideInput.nullableLongs("t", Array(0L, 0L, 1L), Array(false, true, true)),
          WideInput.nullableStrings("s", Array("b", "", "a"), Array(true, false, true)),
        ),
        1,
      )
      .sortColumn(0, descending = false, Some(1))
    both(planned) shouldBe List(
      Vector(Cell.Int64(0L), Cell.Null),
      Vector(Cell.Int64(1L), Cell.Utf8("a")),
      Vector(Cell.Null, Cell.Utf8("b")),
    )
  }

  "a descending second key" should "keep a null last" in {
    val source = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("n", Array(1, 1, 1, 0)),
        WideInput.nullableStrings("s", Array("a", "", "b", "a"), Array(false, true, true, true)),
      ),
      1,
    )
    val planned = DatasetPlans(
      WideRel.map(source.plan)(rel =>
        Rel.Sort(rel, SortKey.fromPairs(Vector((0, false), (1, true)))),
      ),
    )
    PhysicalPlanner.lower(planned.plan).map(_.shape) shouldBe Some("WideSort(Scan)")
    both(planned) shouldBe List(
      Vector(Cell.Int32(0), Cell.Utf8("a")),
      Vector(Cell.Int32(1), Cell.Utf8("b")),
      Vector(Cell.Int32(1), Cell.Utf8("")),
      Vector(Cell.Int32(1), Cell.Null),
    )
  }

  "a null double" should "follow every present value" in {
    val source = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableDoubles("x", Array(0.0, -1.0, 0.0), Array(false, true, true)),
      ),
      1,
    )
    val ascending =
      DatasetPlans(
        WideRel.map(source.plan)(rel => Rel.Sort(rel, SortKey.fromPairs(Vector((0, false))))),
      )
    PhysicalPlanner.lower(ascending.plan).map(_.shape) shouldBe Some("WideSort(Scan)")
    both(ascending) shouldBe List(
      Vector(Cell.Float64(-1.0)),
      Vector(Cell.Float64(0.0)),
      Vector(Cell.Null),
    )
    val descending =
      DatasetPlans(
        WideRel.map(source.plan)(rel => Rel.Sort(rel, SortKey.fromPairs(Vector((0, true))))),
      )
    both(descending) shouldBe List(
      Vector(Cell.Float64(0.0)),
      Vector(Cell.Float64(-1.0)),
      Vector(Cell.Null),
    )
  }

  "a null decimal" should "follow every present value" in {
    val source = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableDecimals("v", 4, 2, Array(0L, -100L, 0L), Array(false, true, true)),
      ),
      1,
    )
    val ascending =
      DatasetPlans(
        WideRel.map(source.plan)(rel => Rel.Sort(rel, SortKey.fromPairs(Vector((0, false))))),
      )
    PhysicalPlanner.lower(ascending.plan).map(_.shape) shouldBe Some("WideSort(Scan)")
    both(ascending) shouldBe List(
      Vector(Cell.Decimal(4, 2, -100L)),
      Vector(Cell.Decimal(4, 2, 0L)),
      Vector(Cell.Null),
    )
    val descending =
      DatasetPlans(
        WideRel.map(source.plan)(rel => Rel.Sort(rel, SortKey.fromPairs(Vector((0, true))))),
      )
    both(descending) shouldBe List(
      Vector(Cell.Decimal(4, 2, 0L)),
      Vector(Cell.Decimal(4, 2, -100L)),
      Vector(Cell.Null),
    )
  }

  "a decimal and a string" should "break ties on the second key" in {
    val source = DatasetPlans.ofColumns(
      Vector(
        WideInput.decimals("v", 4, 2, Array(100L, 100L, 50L)),
        WideInput.strings("s", Array("b", "a", "c")),
      ),
      1,
    )
    val planned = DatasetPlans(
      WideRel.map(source.plan)(rel =>
        Rel.Sort(rel, SortKey.fromPairs(Vector((0, true), (1, false)))),
      ),
    )
    PhysicalPlanner.lower(planned.plan).map(_.shape) shouldBe Some("WideSort(Scan)")
    both(planned) shouldBe List(
      Vector(Cell.Decimal(4, 2, 100L), Cell.Utf8("a")),
      Vector(Cell.Decimal(4, 2, 100L), Cell.Utf8("b")),
      Vector(Cell.Decimal(4, 2, 50L), Cell.Utf8("c")),
    )
  }

  "three keys including a decimal" should "break ties on the later keys" in {
    val source = DatasetPlans.ofColumns(
      Vector(
        WideInput.decimals("v", 4, 2, Array(100L, 100L, 50L, 100L)),
        WideInput.strings("s", Array("a", "a", "c", "b")),
        WideInput.ints("id", Array(1, 2, 3, 4)),
      ),
      1,
    )
    val planned = DatasetPlans(
      WideRel.map(source.plan)(rel =>
        Rel.Sort(rel, SortKey.fromPairs(Vector((0, true), (1, false), (2, true)))),
      ),
    )
    PhysicalPlanner.lower(planned.plan).map(_.shape) shouldBe Some("WideSort(Scan)")
    both(planned) shouldBe List(
      Vector(Cell.Decimal(4, 2, 100L), Cell.Utf8("a"), Cell.Int32(2)),
      Vector(Cell.Decimal(4, 2, 100L), Cell.Utf8("a"), Cell.Int32(1)),
      Vector(Cell.Decimal(4, 2, 100L), Cell.Utf8("b"), Cell.Int32(4)),
      Vector(Cell.Decimal(4, 2, 50L), Cell.Utf8("c"), Cell.Int32(3)),
    )
  }

  "a float second key" should "be refused" in {
    val rows = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("n", Array(1, 0)),
        WideInput.doubles("x", Array(1.0, 0.0)),
      ),
      1,
    )
    an[IllegalArgumentException] should be thrownBy {
      rows.sortColumn(0, descending = false, Some(1))
    }
  }

  "a negative limit" should "be refused" in {
    an[IllegalArgumentException] should be thrownBy numbers.limitColumns(-1)
  }

  "a string payload" should "follow the int key across partitions" in {
    val planned = DatasetPlans
      .ofColumns(
        Vector(
          WideInput.ints("n", Array(3, 1, 4, 2)),
          WideInput.strings("s", Array("c", "a", "d", "b")),
        ),
        2,
      )
      .sortColumn(0, descending = false)
    both(planned) shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("a")),
      Vector(Cell.Int32(2), Cell.Utf8("b")),
      Vector(Cell.Int32(3), Cell.Utf8("c")),
      Vector(Cell.Int32(4), Cell.Utf8("d")),
    )
  }

  it should "match row oracle for text top-n with nulls, ties, directions, and unicode" in {
    val strings = Array(
      "zeta",
      "",
      "\uffff",
      "alpha",
      "\ud83d\ude00",
      "alpha",
      "\u00e9",
      "beta",
      "",
      "alpha",
      "gamma",
      "\ud83d\ude01",
    )
    val present = Array(
      true, false, true, true, true, true, true, false, true, true, true, true,
    )
    val ids = strings.indices.toArray
    val data = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableStrings("s", strings, present),
        WideInput.ints("id", ids),
      ),
      3,
    )
    for
      descending <- Seq(false, true)
      nullsFirst <- Seq(false, true)
      limit <- Seq(0, 1, 3, 5, strings.length, strings.length + 2)
    do
      val key = SortKey(0, descending = descending, nullsFirst = nullsFirst)
      val planned = DatasetPlans(
        WideRel.map(data.plan)(rel => Rel.Limit(Rel.Sort(rel, Vector(key)), limit, 0)),
      )
      both(planned)
  }

  private def numbers: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("n", Array(0, 2, -1, 0), Array(false, true, true, true)),
        WideInput.ints("id", Array(0, 1, 2, 3)),
      ),
      1,
    )

  private def ties: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("n", Array(1, 0, 1, 0)),
        WideInput.ints("id", Array(0, 1, 2, 3)),
      ),
      1,
    )

  private def counts: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 1, 2, 2, 3)),
        WideInput.ints("m", Array(10, 10, 10, 4, 4, 7)),
      ),
      2,
    )

  private def both(planned: Dataset[Row]): List[Vector[Cell]] =
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    val columnar = planned.collect().toList.map(_.cells)
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val rows = planned.collect().toList.map(_.cells)
    columnar shouldBe rows
    columnar
