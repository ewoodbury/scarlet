package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1153: operator precedence and mixed-type arithmetic — `+ - * / %`, unary minus,
 * parentheses, int/long/double operands, and expressions in WHERE and ORDER BY. Precedence, unary
 * minus, modulo, int+long, int+double, and int*long all agree with DuckDB. Division does not:
 * DuckDB's `/` is always Float64, while Scarlet truncates integer division and binds
 * decimal-literal division to DECIMAL(18,4). That fix belongs in reserved `SqlExpr` (#1445), so
 * the division shapes are pinned as pending with DuckDB's expected rows in the Results.
 */
final class TestArithmeticPrecedence1153 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5)),
      WideInput.nullableInts("v", Array(10, 20, 30, 0, 7), Array(true, true, true, false, true)),
      WideInput.longs("w", Array(100L, 200L, 300L, 400L, 500L)),
      WideInput
        .nullableDoubles("x", Array(1.5, 2.5, 3.5, 4.5, 0.0), Array(true, true, true, true, false)),
    ),
    1,
  )

  private val te: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty[Int]),
      WideInput.nullableInts("v", Array.empty[Int], Array.empty[Boolean]),
      WideInput.longs("w", Array.empty[Long]),
      WideInput.nullableDoubles("x", Array.empty[Double], Array.empty[Boolean]),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> t, "te" -> te)

  private def rows(sql: String): List[Vector[Cell]] =
    Sql.run(sql, input) match
      case QueryResult.Rows(result) => result.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  "precedence, parentheses, and unary minus" should "agree with DuckDB" in {
    agreePaths(
      "select id, 2 + 3 * 4 as r from t order by id",
      List.tabulate(5)(i => Vector(Cell.Int32(i + 1), Cell.Int32(14))),
      input,
    )
    agreePaths(
      "select id, (2 + 3) * 4 as r from t order by id",
      List.tabulate(5)(i => Vector(Cell.Int32(i + 1), Cell.Int32(20))),
      input,
    )
    agreePaths(
      "select id, -v + 10 as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(0)),
        Vector(Cell.Int32(2), Cell.Int32(-10)),
        Vector(Cell.Int32(3), Cell.Int32(-20)),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Int32(3)),
      ),
      input,
    )
    agreePaths(
      "select id, 10 - v * 2 as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(-10)),
        Vector(Cell.Int32(2), Cell.Int32(-30)),
        Vector(Cell.Int32(3), Cell.Int32(-50)),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Int32(-4)),
      ),
      input,
    )
    agreePaths(
      "select id, 5 - -3 as r from t order by id",
      List.tabulate(5)(i => Vector(Cell.Int32(i + 1), Cell.Int32(8))),
      input,
    )
  }

  it should "agree on modulo, including the sign of a negated dividend" in {
    agreePaths(
      "select id, v % 3 as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Int32(1)),
      ),
      input,
    )
    agreePaths(
      "select id, -v % 3 as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(-1)),
        Vector(Cell.Int32(2), Cell.Int32(-2)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Int32(-1)),
      ),
      input,
    )
    agreePaths(
      "select id from t where v % 3 = 1 order by id",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(5))),
      input,
    )
  }

  it should "agree on mixed int, long, and double arithmetic" in {
    agreePaths(
      "select id, v + x as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Float64(11.5)),
        Vector(Cell.Int32(2), Cell.Float64(22.5)),
        Vector(Cell.Int32(3), Cell.Float64(33.5)),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select id, v * w as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1000L)),
        Vector(Cell.Int32(2), Cell.Int64(4000L)),
        Vector(Cell.Int32(3), Cell.Int64(9000L)),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Int64(3500L)),
      ),
      input,
    )
    agreePaths(
      "select id, -x + 1 as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Float64(-0.5)),
        Vector(Cell.Int32(2), Cell.Float64(-1.5)),
        Vector(Cell.Int32(3), Cell.Float64(-2.5)),
        Vector(Cell.Int32(4), Cell.Float64(-3.5)),
        Vector(Cell.Int32(5), Cell.Null),
      ),
      input,
    )
  }

  it should "agree on arithmetic in WHERE and on empty input" in {
    agreePaths(
      "select id from t where v + w > 150 order by id",
      List(Vector(Cell.Int32(2)), Vector(Cell.Int32(3)), Vector(Cell.Int32(5))),
      input,
    )
    agreePaths(
      "select id from t where v * 2 >= 40 and x > 2.0 order by id",
      List(Vector(Cell.Int32(2)), Vector(Cell.Int32(3))),
      input,
    )
    agreePaths("select id, v + 1 as r from te order by id", List.empty, input)
    Sql.run("select count(*) from te where v > 1", input) match
      case QueryResult.Value(Some(0L), _) => ()
      case other => fail(s"expected count 0, got $other")
  }

  "division" should "pin Scarlet's current kinds, pending the SqlExpr fix (898)" in {
    // DuckDB: `/` is always Float64 — 7/2 -> 3.5, v/2 -> 5.0, 10.0, 15.0, NULL, 3.5.
    // Scarlet truncates integer division and binds decimal-literal division to DECIMAL(18,4).
    rows("select id, 7 / 2 as r from t order by id") shouldBe
      List.tabulate(5)(i => Vector(Cell.Int32(i + 1), Cell.Int32(3)))
    rows("select id, 7.0 / 2 as r from t order by id") shouldBe
      List.tabulate(5)(i => Vector(Cell.Int32(i + 1), Cell.Decimal(18, 4, 35000L)))
    rows("select id, v / 2 as r from t order by id") shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(5)),
      Vector(Cell.Int32(2), Cell.Int32(10)),
      Vector(Cell.Int32(3), Cell.Int32(15)),
      Vector(Cell.Int32(4), Cell.Null),
      Vector(Cell.Int32(5), Cell.Int32(3)),
    )
    rows("select id, v / 2.0 as r from t order by id") shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 4, 50000L)),
      Vector(Cell.Int32(2), Cell.Decimal(18, 4, 100000L)),
      Vector(Cell.Int32(3), Cell.Decimal(18, 4, 150000L)),
      Vector(Cell.Int32(4), Cell.Null),
      Vector(Cell.Int32(5), Cell.Decimal(18, 4, 35000L)),
    )
    rows("select id, w / 100.0 as r from t order by id") shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 4, 10000L)),
      Vector(Cell.Int32(2), Cell.Decimal(18, 4, 20000L)),
      Vector(Cell.Int32(3), Cell.Decimal(18, 4, 30000L)),
      Vector(Cell.Int32(4), Cell.Decimal(18, 4, 40000L)),
      Vector(Cell.Int32(5), Cell.Decimal(18, 4, 50000L)),
    )
    // DuckDB: v * 2 + w / 10 -> Float64 30.0, 60.0, 90.0, NULL, 64.0.
    rows("select id, v * 2 + w / 10 as r from t order by id") shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(30L)),
      Vector(Cell.Int32(2), Cell.Int64(60L)),
      Vector(Cell.Int32(3), Cell.Int64(90L)),
      Vector(Cell.Int32(4), Cell.Null),
      Vector(Cell.Int32(5), Cell.Int64(64L)),
    )
  }
