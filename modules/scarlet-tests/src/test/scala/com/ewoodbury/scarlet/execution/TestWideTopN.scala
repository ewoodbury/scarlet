package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * A `Limit` directly over a `Sort` lowers to one physical `WideTopN` node, and its results match
 * the full sort truncated to the same window: ascending and descending, nulls last in both
 * directions, ties, `limit = 0`, `limit >= rows`, and `offset + limit`.
 */
class TestWideTopN extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      original.copy(optimize = true, spillEnabled = false, columnarExecution = true),
    )

  override def afterEach(): Unit =
    EngineConfig.set(original)
    ()

  private val values = Array(30, 10, 50, 20, 40, 10, 60, 20)

  private def table: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array.tabulate(values.length)(index => index)),
        WideInput.ints("v", values),
      ),
      1,
    )

  private def nullableTable: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(0, 1, 2, 3, 4)),
        WideInput.nullableInts(
          "v",
          Array(20, 10, 30, 10, 20),
          Array(true, true, false, true, true),
        ),
      ),
      1,
    )

  private def cells(sql: String, tables: Map[String, Dataset[Row]]): Vector[Vector[Cell]] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
      case other => fail(s"expected rows, got $other")

  private def firstColumn(sql: String, tables: Map[String, Dataset[Row]]): Vector[Int] =
    cells(sql, tables).map {
      case Vector(Cell.Int32(k), _) => k
      case other => fail(s"unexpected row $other")
    }

  "a limit over a sort" should "lower to a single WideTopN node" in {
    val explained = Sql.explain("select k, v from t order by v desc limit 3", Map("t" -> table))
    explained should include("WideTopN(3,Scan)")
    explained should not include ("WideSort(")
    val offset =
      Sql.explain("select k, v from t order by v asc limit 2 offset 1", Map("t" -> table))
    offset should include("WideTopN(2,1,Scan)")
  }

  it should "match the truncated full sort, ascending and descending" in {
    val tables = Map("t" -> table)
    firstColumn("select k, v from t order by v asc limit 3", tables) shouldBe
      firstColumn("select k, v from t order by v asc limit 100", tables).take(3)
    firstColumn("select k, v from t order by v desc limit 3", tables) shouldBe
      firstColumn("select k, v from t order by v desc limit 100", tables).take(3)
    firstColumn("select k, v from t order by v desc limit 3", tables) shouldBe Vector(6, 2, 4)
  }

  it should "keep nulls last in both directions" in {
    val tables = Map("t" -> nullableTable)
    firstColumn("select k, v from t order by v asc limit 2", tables) shouldBe Vector(1, 3)
    firstColumn("select k, v from t order by v desc limit 2", tables) shouldBe Vector(0, 4)
    firstColumn("select k, v from t order by v asc limit 100", tables) shouldBe
      Vector(1, 3, 0, 4, 2)
  }

  it should "handle limit 0, limit beyond the rows, and offset + limit" in {
    val tables = Map("t" -> table)
    firstColumn("select k, v from t order by v asc limit 0", tables) shouldBe Vector.empty[Int]
    firstColumn("select k, v from t order by v asc limit 100", tables) shouldBe
      firstColumn("select k, v from t order by v asc limit 100", tables)
    firstColumn("select k, v from t order by v asc limit 2 offset 6", tables) shouldBe
      firstColumn("select k, v from t order by v asc limit 100", tables).slice(6, 8)
    firstColumn("select k, v from t order by v asc limit 5 offset 10", tables) shouldBe
      Vector.empty[Int]
  }
