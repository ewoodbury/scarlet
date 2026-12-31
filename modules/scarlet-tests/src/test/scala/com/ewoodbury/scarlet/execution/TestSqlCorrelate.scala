package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Equality correlation on one outer column. A scalar is null when that key has no inner row, and
 * the query fails when the key has two. `IN` and `EXISTS` keep the outer row when one inner row
 * matches. A null selected `IN` key makes `NOT IN` unknown for the outer rows of that key.
 */
class TestSqlCorrelate extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "a correlated scalar" should "keep one value and null for a missing key" in {
    cells(
      """select id, (select v from u where u.id = t.id) as v
        |from t order by id""".stripMargin,
      Map("t" -> outer, "u" -> single),
    ) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Int32(3), Cell.Int32(30)),
      Vector(Cell.Null, Cell.Null),
    )
    cells(
      """select id from t
        |where n = (select v from u where u.id = t.id)
        |order by id""".stripMargin,
      Map("t" -> outer, "u" -> single),
    ) shouldBe Vector(Vector(Cell.Int32(1)))
  }

  "two correlated rows" should "fail the query" in {
    refused(
      "select id, (select v from u where u.id = t.id) as v from t",
      "more than one row",
      Map("t" -> outer, "u" -> doubled),
    )
  }

  "a correlated in" should "match the selected key after the equality" in {
    cells(
      """select id from t
        |where id in (select n from u where u.g = t.g)
        |order by id""".stripMargin,
      Map("t" -> outer, "u" -> grouped),
    ) shouldBe Vector(Vector(Cell.Int32(1)))
    cells(
      """select id from t
        |where id not in (select n from u where u.g = t.g)
        |order by id""".stripMargin,
      Map("t" -> outer, "u" -> grouped),
    ) shouldBe Vector(Vector(Cell.Int32(3)), Vector(Cell.Null))
  }

  "a correlated in on the equality column" should "match that key" in {
    val side = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(7, 8)),
        WideInput.ints("n", Array(7, 1)),
      ),
      2,
    )
    val keys = DatasetPlans.ofColumns(Vector(WideInput.ints("g", Array(7, 9))), 2)
    cells(
      """select id from side
        |where id in (select g from keys where keys.g = side.n)
        |order by id""".stripMargin,
      Map("side" -> side, "keys" -> keys),
    ) shouldBe Vector(Vector(Cell.Int32(7)))
  }

  "a null on the correlated in key" should "keep the outer id that does not match" in {
    val side = DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array(1, 2))), 2)
    val keys = DatasetPlans.ofColumns(
      Vector(WideInput.nullableInts("g", Array(1, 0), Array(true, false))),
      2,
    )
    cells(
      """select id from side
        |where id not in (select g from keys where keys.g = side.id)
        |order by id""".stripMargin,
      Map("side" -> side, "keys" -> keys),
    ) shouldBe Vector(Vector(Cell.Int32(2)))
  }

  "a correlated not in" should "keep extra columns and repeated misses" in {
    val side = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 3, 3)),
        WideInput.ints("c", Array(8, 9, 4)),
        WideInput.ints("g", Array(7, 8, 8)),
      ),
      2,
    )
    cells(
      """select id, c from side
        |where id not in (select n from u where u.g = side.g)
        |order by id, c""".stripMargin,
      Map("side" -> side, "u" -> grouped),
    ) shouldBe Vector(
      Vector(Cell.Int32(3), Cell.Int32(4)),
      Vector(Cell.Int32(3), Cell.Int32(9)),
    )
  }

  "a decimal correlated in" should "match the selected key" in {
    val inner = DatasetPlans.ofColumns(
      Vector(
        WideInput.decimals("key", 4, 2, Array(150L, 250L)),
        WideInput.ints("n", Array(1, 9)),
      ),
      2,
    )
    cells(
      """select id from t
        |where id in (select n from u where u.key = t.key)
        |order by id""".stripMargin,
      Map("t" -> decOuter, "u" -> inner),
    ) shouldBe Vector(Vector(Cell.Int32(1)))
  }

  "a grouped correlated in" should "stay rejected" in {
    refused(
      """select id from t where id in (
          |select n from u where u.g = t.g group by n)""".stripMargin,
      "in needs one key",
      Map("t" -> outer, "u" -> grouped),
    )
  }

  "a null correlated in key" should "poison only the outer rows of that key" in {
    val side = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 3, 5, 9)),
        WideInput.ints("g", Array(7, 8, 8, 8)),
      ),
      2,
    )
    val keys = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("g", Array(7, 8, 8)),
        WideInput.nullableInts("n", Array(4, 9, 0), Array(true, true, false)),
      ),
      2,
    )
    val tables = Map("side" -> side, "u" -> keys)
    cells(
      """select id from side
        |where id not in (select n from u where u.g = side.g)
        |order by id""".stripMargin,
      tables,
    ) shouldBe Vector(Vector(Cell.Int32(1)))
    cells(
      """select id from side
        |where id in (select n from u where u.g = side.g)
        |order by id""".stripMargin,
      tables,
    ) shouldBe Vector(Vector(Cell.Int32(9)))
  }

  "a null correlation key" should "keep the outer row when the inner list is empty" in {
    val side = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array(1, 3, 0, 4, 0), Array(true, true, false, true, false)),
        WideInput.nullableInts("g", Array(7, 0, 6, 8, 8), Array(true, false, true, true, true)),
      ),
      2,
    )
    val keys = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("g", Array(7, 8)),
        WideInput.ints("n", Array(1, 9)),
      ),
      2,
    )
    cells(
      """select id from side
        |where id not in (select n from u where u.g = side.g)
        |order by id""".stripMargin,
      Map("side" -> side, "u" -> keys),
    ) shouldBe Vector(
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(4)),
      Vector(Cell.Null),
    )
  }

  "a null on the joined key" should "drop that outer row and keep an empty match" in {
    cells(
      """select id from t
        |where id not in (select n from u where u.g = t.g)
        |order by id""".stripMargin,
      Map("t" -> outer, "u" -> groupedNull),
    ) shouldBe Vector(Vector(Cell.Null))
  }

  "exists" should "keep an outer row with one equal inner row" in {
    cells(
      """select id from t
        |where exists (select * from u where u.id = t.id)
        |order by id""".stripMargin,
      Map("t" -> outer, "u" -> single),
    ) shouldBe Vector(Vector(Cell.Int32(1)), Vector(Cell.Int32(3)))
  }

  "a long correlation" should "keep the matching value" in {
    cells(
      """select id, (select v from u where u.id = t.id) as v
        |from t order by id""".stripMargin,
      Map("t" -> longOuter, "u" -> longInner),
    ) shouldBe Vector(
      Vector(Cell.Int64(1L), Cell.Int32(10)),
      Vector(Cell.Int64(2L), Cell.Null),
    )
  }

  "a decimal correlation" should "require the same precision and scale" in {
    cells(
      """select id, (select v from u where u.key = t.key) as v
        |from t order by id""".stripMargin,
      Map("t" -> decOuter, "u" -> decInner),
    ) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Null),
    )
    refused(
      "select id, (select v from u where u.key = t.key) as v from t",
      "same int, long, decimal, or text",
      Map("t" -> decOuter, "u" -> decWide),
    )
  }

  "an uncorrelated scalar over a derived table" should "run once" in {
    cells(
      """select id, (select id from (select id from u where id = 3) s) as m
        |from t order by id""".stripMargin,
      Map("t" -> outer, "u" -> single),
    ) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Int32(3)),
      Vector(Cell.Int32(3), Cell.Int32(3)),
      Vector(Cell.Null, Cell.Int32(3)),
    )
  }

  "a non-equality correlation" should "stay rejected" in {
    refused(
      "select id, (select v from u where u.id > t.id) as v from t",
      "correlated",
      Map("t" -> outer, "u" -> single),
    )
  }

  private def outer: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array(1, 0, 3), Array(true, false, true)),
        WideInput.ints("n", Array(10, 0, 40)),
        WideInput.ints("g", Array(7, 0, 8)),
      ),
      2,
    )

  private def single: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 3)),
        WideInput.ints("v", Array(10, 30)),
        WideInput.ints("g", Array(7, 8)),
        WideInput.ints("n", Array(1, 9)),
      ),
      2,
    )

  private def doubled: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 1)),
        WideInput.ints("v", Array(10, 11)),
      ),
      2,
    )

  private def grouped: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("g", Array(7, 7, 8)),
        WideInput.ints("n", Array(1, 4, 9)),
      ),
      2,
    )

  private def groupedNull: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("g", Array(7, 8)),
        WideInput.nullableInts("n", Array(1, 0), Array(true, false)),
      ),
      2,
    )

  private def longOuter: Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.longs("id", Array(1L, 2L))), 2)

  private def longInner: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.longs("id", Array(1L)),
        WideInput.ints("v", Array(10)),
      ),
      2,
    )

  private def decOuter: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2)),
        WideInput.decimals("key", 4, 2, Array(150L, 250L)),
      ),
      2,
    )

  private def decInner: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.decimals("key", 4, 2, Array(150L)),
        WideInput.ints("v", Array(10)),
      ),
      2,
    )

  private def decWide: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.decimals("key", 6, 2, Array(150L)),
        WideInput.ints("v", Array(10)),
      ),
      2,
    )

  private def cells(
      sql: String,
      tables: Map[String, Dataset[Row]],
  ): Vector[Vector[Cell]] =
    val columnar = run(sql, tables, columnar = true)
    val rows = run(sql, tables, columnar = false)
    columnar shouldBe rows
    columnar

  private def run(
      sql: String,
      tables: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): Vector[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Rows(found) =>
        val shape = PhysicalPlanner.lower(found.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        found.collect().toVector.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")
      case QueryResult.Value(None, _) => fail("expected a scalar value")
