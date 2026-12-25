package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{
  ColumnCompare,
  ColumnLiteral,
  CompareOp,
  EngineConfig,
  WideInput,
}
import com.ewoodbury.scarlet.support.Check

/**
 * Equality and inequality of a string column against a literal.
 *
 * A null cell does not pass. A null literal is refused. Order and `LIKE` use the string, not the
 * dictionary code.
 */
class TestStringFilter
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
        columnarBatchSize = 4,
        threadPoolSize = 2,
        defaultPartitions = 2,
        spillEnabled = false,
      ),
    )

  private val phrases = WideInput.nullableStrings(
    "phrase",
    Array("a", "", "a", "b", ""),
    Array(true, true, false, true, true),
  )
  private val ids = WideInput.ints("id", Array(1, 2, 3, 4, 5))

  private def table: Dataset[Row] =
    DatasetPlans.ofColumns(Vector(ids, phrases), 2)

  "equality" should "keep the present matches" in {
    val planned = table.filterColumn(1, ColumnCompare(CompareOp.Eq, ColumnLiteral.Utf8("a")))
    idsOf(planned) shouldBe Vector(1)
  }

  "inequality" should "drop a null and an empty string" in {
    val planned = table.filterColumn(1, ColumnCompare(CompareOp.Ne, ColumnLiteral.Utf8("")))
    idsOf(planned) shouldBe Vector(1, 4)
  }

  "a missing literal" should "keep every present row when not equal" in {
    val planned = table.filterColumn(1, ColumnCompare(CompareOp.Ne, ColumnLiteral.Utf8("z")))
    idsOf(planned) shouldBe Vector(1, 2, 4, 5)
  }

  "a null literal" should "be refused" in {
    @SuppressWarnings(Array("org.wartremover.warts.Null"))
    val missing: String = null
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = ColumnCompare(CompareOp.Eq, ColumnLiteral.Utf8(missing))
    }
    thrown.getMessage should include("must not be null")
  }

  "ordering" should "compare the string" in {
    val compare = ColumnCompare(CompareOp.Gt, ColumnLiteral.Utf8("a"))
    val planned = table.filterColumn(1, compare)
    idsOf(planned) shouldBe Vector(4)
  }

  "ordering" should "keep the present rows on the boundary for Ge, Le, and Lt" in {
    val ge = ColumnCompare(CompareOp.Ge, ColumnLiteral.Utf8("a"))
    idsOf(table.filterColumn(1, ge)) shouldBe Vector(1, 4)
    val le = ColumnCompare(CompareOp.Le, ColumnLiteral.Utf8("a"))
    idsOf(table.filterColumn(1, le)) shouldBe Vector(1, 2, 5)
    val lt = ColumnCompare(CompareOp.Lt, ColumnLiteral.Utf8("b"))
    idsOf(table.filterColumn(1, lt)) shouldBe Vector(1, 2, 5)
  }

  "like" should "match a pattern and drop a null" in {
    val planned = table.filterColumn(1, ColumnCompare(CompareOp.Like, ColumnLiteral.Utf8("%a%")))
    idsOf(planned) shouldBe Vector(1)
  }

  "not like" should "keep a present string that does not match" in {
    val planned =
      table.filterColumn(1, ColumnCompare(CompareOp.Unlike, ColumnLiteral.Utf8("%a%")))
    idsOf(planned) shouldBe Vector(2, 4, 5)
  }

  private def idsOf(planned: Dataset[Row]): Vector[Int] =
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    val columnar = ids(planned)
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val rows = ids(planned)
    columnar shouldBe rows
    columnar

  private def ids(planned: Dataset[Row]): Vector[Int] =
    planned
      .collect()
      .map(row => Check.first(row.cells))
      .collect { case Cell.Int32(value) => value }
      .toVector
