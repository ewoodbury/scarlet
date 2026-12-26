package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{WideColumns, WideInput}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{ParquetPredicateEval, PredicatePrune}

/**
 * Pins the row-group filter: the statistics predicates unit by unit (a group is skipped only when
 * its statistics prove it empty, never on a bound the file does not give), the smart constructors'
 * validation, and end to end — a skipped group's rows are exactly the rows a post-read group
 * filter would drop, and a filter on one column works while projecting another.
 */
class TestParquetFilter extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val idSchema = Vector(ColumnField("id", ColumnKind.Int32))

  "an IntRange predicate" should "keep a group whose bounds overlap the range" in {
    val stats = ColumnStatistics("id", 100, None, Some(1L), Some(100L))
    RowGroupFilter.IntRange("id", 50, 60).mayMatch(stats) shouldBe true
    RowGroupFilter.IntRange("id", 101, 200).mayMatch(stats) shouldBe false
    RowGroupFilter.IntRange("id", -200, -101).mayMatch(stats) shouldBe false
  }

  it should "keep a group whose bounds the file does not give" in {
    val stats = ColumnStatistics("id", 100, Some(0L), None, None)
    RowGroupFilter.IntRange("id", 50, 60).mayMatch(stats) shouldBe true
  }

  it should "skip an entirely null group" in {
    val stats = ColumnStatistics("id", 100, Some(100L), None, None)
    RowGroupFilter.IntRange("id", 50, 60).mayMatch(stats) shouldBe false
    RowGroupFilter.notNull("id").mayMatch(stats) shouldBe false
  }

  it should "keep a NotNull group that holds any value, and skip one that holds none" in {
    RowGroupFilter
      .notNull("score")
      .mayMatch(ColumnStatistics("score", 100, Some(40L), None, None)) shouldBe true
    RowGroupFilter
      .notNull("score")
      .mayMatch(ColumnStatistics("score", 100, None, None, None)) shouldBe true
    RowGroupFilter
      .notNull("score")
      .mayMatch(ColumnStatistics("score", 100, Some(100L), None, None)) shouldBe false
  }

  it should "keep every group when it names another column" in {
    val stats = ColumnStatistics("other", 100, Some(100L), Some(1L), Some(1L))
    RowGroupFilter.IntRange("id", 50, 60).mayMatch(stats) shouldBe true
    RowGroupFilter.notNull("id").mayMatch(stats) shouldBe true
  }

  "the filter constructors" should "validate their bounds and columns" in {
    RowGroupFilter.between("id", 1, 10) shouldBe RowGroupFilter.IntRange("id", 1, 10)
    RowGroupFilter.notNull("id") shouldBe RowGroupFilter.NotNull("id")
    intercept[IllegalArgumentException](RowGroupFilter.between("id", 10, 1)).getMessage should
      include("above the high bound")
    RowGroupFilter.requireKnown(RowGroupFilter.notNull("id"), idSchema)
    val unknown = intercept[IllegalArgumentException](
      RowGroupFilter.requireKnown(RowGroupFilter.notNull("nope"), idSchema),
    )
    unknown.getMessage should include("not in the schema")
  }

  "a filtered read" should "skip only the groups the statistics prove empty, keeping whole groups" in {
    val rows = (1 to 200).toArray
    val data = DatasetPlans.ofColumns(Vector(WideInput.ints("id", rows)), 1)
    withTempPath { path =>
      ParquetWriter.write(data, path, rowGroupRows = 100)
      // Groups: ids 1..100 (max 100 < 150, skipped) and 101..200 (kept whole, even below 150).
      val filtered = ParquetReader.read(
        path,
        idSchema,
        filter = Some(RowGroupFilter.IntRange("id", 150, 300)),
      )
      cellsOf(filtered) shouldBe (101 to 200).map(i => Vector(Cell.Int32(i))).toVector
      val unfiltered = ParquetReader.read(path, idSchema)
      cellsOf(unfiltered) shouldBe (1 to 200).map(i => Vector(Cell.Int32(i))).toVector
    }
  }

  it should "skip an entirely null group with NotNull" in {
    val ids = (1 to 200).toArray
    val scores = Array.tabulate(200)(i => i.toDouble)
    val present = Array.tabulate(200)(i => i >= 100)
    val data = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", ids),
        WideInput.nullableDoubles("score", scores, present),
      ),
      1,
    )
    val schema =
      Vector(ColumnField("id", ColumnKind.Int32), ColumnField("score", ColumnKind.Float64))
    withTempPath { path =>
      ParquetWriter.write(data, path, rowGroupRows = 100)
      val filtered = ParquetReader.read(
        path,
        schema,
        filter = Some(RowGroupFilter.notNull("score")),
      )
      cellsOf(filtered).map(row => row.headOption) shouldBe (100 to 199)
        .map(i => Option(Cell.Int32(i + 1)))
        .toVector
    }
  }

  it should "filter on a column it does not project" in {
    val rows = (1 to 200).toArray
    val data = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", rows),
        WideInput.strings("name", rows.map(i => s"name$i")),
      ),
      1,
    )
    val schema = Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("name", ColumnKind.Utf8),
    )
    withTempPath { path =>
      ParquetWriter.write(data, path, rowGroupRows = 100)
      val filtered = ParquetReader.read(
        path,
        schema,
        projection = Some(Vector("name")),
        filter = Some(RowGroupFilter.IntRange("id", 150, 300)),
      )
      cellsOf(filtered) shouldBe (101 to 200).map(i => Vector(Cell.Utf8(s"name$i"))).toVector
    }
  }

  it should "keep every group when the range covers the file" in {
    val rows = (1 to 50).toArray
    val data = DatasetPlans.ofColumns(Vector(WideInput.ints("id", rows)), 1)
    withTempPath { path =>
      ParquetWriter.write(data, path, rowGroupRows = 10)
      val filtered = ParquetReader.read(
        path,
        idSchema,
        filter = Some(RowGroupFilter.IntRange("id", 0, 1000)),
      )
      cellsOf(filtered) shouldBe (1 to 50).map(i => Vector(Cell.Int32(i))).toVector
    }
  }

  "the pushed TablePredicate pruning" should "keep only groups that can match" in {
    val schema = Vector(ColumnField("id", ColumnKind.Int32))
    val stats = Vector(ColumnStatistics("id", 100, Some(0L), Some(1L), Some(10L)))
    def cmp(op: TableCompareOp, value: Int): TablePredicate =
      TablePredicate.Compare("id", op, Cell.Int32(value))
    PredicatePrune.mayMatch(cmp(TableCompareOp.Gt, 9), schema, stats) shouldBe true
    PredicatePrune.mayMatch(cmp(TableCompareOp.Gt, 10), schema, stats) shouldBe false
    PredicatePrune.mayMatch(cmp(TableCompareOp.Ge, 10), schema, stats) shouldBe true
    PredicatePrune.mayMatch(cmp(TableCompareOp.Ge, 11), schema, stats) shouldBe false
    PredicatePrune.mayMatch(cmp(TableCompareOp.Lt, 2), schema, stats) shouldBe true
    PredicatePrune.mayMatch(cmp(TableCompareOp.Lt, 1), schema, stats) shouldBe false
    PredicatePrune.mayMatch(cmp(TableCompareOp.Le, 1), schema, stats) shouldBe true
    PredicatePrune.mayMatch(cmp(TableCompareOp.Le, 0), schema, stats) shouldBe false
    PredicatePrune.mayMatch(cmp(TableCompareOp.Eq, 5), schema, stats) shouldBe true
    PredicatePrune.mayMatch(cmp(TableCompareOp.Eq, 11), schema, stats) shouldBe false
    PredicatePrune.mayMatch(cmp(TableCompareOp.Ne, 5), schema, stats) shouldBe true
    PredicatePrune.mayMatch(cmp(TableCompareOp.Like, 5), schema, stats) shouldBe true
    val allNull = Vector(ColumnStatistics("id", 100, Some(100L), None, None))
    PredicatePrune.mayMatch(
      cmp(TableCompareOp.Eq, 5),
      schema,
      allNull,
    ) shouldBe false
    val unknown = Vector(ColumnStatistics("id", 100, None, None, None))
    PredicatePrune.mayMatch(
      cmp(TableCompareOp.Gt, 100),
      schema,
      unknown,
    ) shouldBe true
    PredicatePrune.mayMatch(
      TablePredicate.And(cmp(TableCompareOp.Gt, 1), cmp(TableCompareOp.Lt, 11)),
      schema,
      stats,
    ) shouldBe true
    PredicatePrune.mayMatch(
      TablePredicate.And(cmp(TableCompareOp.Gt, 10), cmp(TableCompareOp.Lt, 2)),
      schema,
      stats,
    ) shouldBe false
    PredicatePrune.mayMatch(
      TablePredicate.Or(cmp(TableCompareOp.Gt, 100), cmp(TableCompareOp.Lt, 2)),
      schema,
      stats,
    ) shouldBe true
    PredicatePrune.mayMatch(
      TablePredicate.IsNull("id"),
      schema,
      stats,
    ) shouldBe false
    PredicatePrune.mayMatch(
      TablePredicate.IsNull("id"),
      schema,
      allNull,
    ) shouldBe true
    PredicatePrune.mayMatch(
      TablePredicate.IsNull("id"),
      schema,
      Vector(ColumnStatistics("id", 100, Some(0L), None, None)),
    ) shouldBe false
    PredicatePrune.mayMatch(
      TablePredicate.IsNotNull("id"),
      schema,
      allNull,
    ) shouldBe false
    PredicatePrune.mayMatch(
      TablePredicate.Not(cmp(TableCompareOp.Gt, 100)),
      schema,
      stats,
    ) shouldBe true
  }

  "a pushed predicate select" should "match the compiled evaluator for a long range with nulls" in {
    val table = WideColumns(
      Vector(
        WideInput.nullableLongs(
          "id",
          Array(1L, 5L, 10L, 15L, 20L, 0L),
          Array(true, true, true, false, true, false),
        ),
      ),
    )
    val columns = table.columns.map(column => column.field.name -> column).toMap
    val predicate = TablePredicate.And(
      TablePredicate.Compare("id", TableCompareOp.Ge, Cell.Int64(5L)),
      TablePredicate.Compare("id", TableCompareOp.Lt, Cell.Int64(20L)),
    )
    val rows = new Array[Int](table.length)
    val count = ParquetPredicateEval.select(predicate, columns, rows, table.length)
    val generic = ParquetPredicateEval.compiled(predicate, columns)
    val expected =
      (0 until table.length)
        .filter(row => generic.eval(row) != ParquetPredicateEval.False)
        .toVector
    rows.take(count).toVector shouldBe expected
  }

  "a duplicated conjunct or disjunct" should "select the same rows as the single predicate" in {
    val table = WideColumns(
      Vector(
        WideInput.nullableLongs(
          "id",
          Array(1L, 5L, 10L, 15L, 20L, 0L),
          Array(true, true, true, false, true, false),
        ),
      ),
    )
    val columns = table.columns.map(column => column.field.name -> column).toMap
    val ge5 = TablePredicate.Compare("id", TableCompareOp.Ge, Cell.Int64(5L))
    val lt20 = TablePredicate.Compare("id", TableCompareOp.Lt, Cell.Int64(20L))
    def selected(predicate: TablePredicate): Vector[Int] =
      val rows = new Array[Int](table.length)
      val count = ParquetPredicateEval.select(predicate, columns, rows, table.length)
      rows.take(count).toVector
    selected(TablePredicate.And(ge5, ge5)) shouldBe selected(ge5)
    selected(TablePredicate.Or(lt20, lt20)) shouldBe selected(lt20)
    selected(TablePredicate.And(ge5, TablePredicate.And(ge5, lt20))) shouldBe
      selected(TablePredicate.And(ge5, lt20))
    selected(TablePredicate.And(ge5, ge5)) shouldBe Vector(1, 2, 4)

  }

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-filter")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

end TestParquetFilter
