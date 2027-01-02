package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** A sort directly above a global window with the same leading keys is already in window order. */
class TestWindowOrderSortElimination1649
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val table: Dataset[Row] = Dataset.fromColumns(
    Vector(
      Column.int32("p", Array(2, 1, 2, 1, 2)),
      Column.int32("k", Array(3, 1, 2, 4, 5)),
      Column.nullableDate("d", Array(30, 10, 20, 0, 40), Array(true, true, true, false, true)),
    ),
  )

  private val tables: Map[String, Dataset[Row]] = Map("t" -> table)

  private def rows(query: String): Vector[Seq[Cell]] =
    Sql.run(query, tables) match
      case QueryResult.Rows(found) => found.collect().toVector.map(_.cells)
      case other => fail(s"expected rows, got $other")

  private def firstCells(found: Vector[Seq[Cell]]): Vector[Cell] =
    found.map { row =>
      row match
        case first +: _ => first
        case _ => fail("expected at least one column")
    }

  "a sort over a global window" should "be dropped when it repeats the window order" in {
    val query =
      "select k, lag(d) over (order by k) as prev from t order by k limit 3"
    val explained = Sql.explain(query, tables)
    explained should include("WideWindow")
    explained should not include "WideSort"
    rows(query) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Date(10)),
      Vector(Cell.Int32(3), Cell.Date(20)),
    )
  }

  it should "keep a sort in the opposite direction" in {
    val query =
      "select k, lag(d) over (order by k) as prev from t order by k desc"
    Sql.explain(query, tables) should include("WideSort")
    firstCells(rows(query)) shouldBe Vector(
      Cell.Int32(5),
      Cell.Int32(4),
      Cell.Int32(3),
      Cell.Int32(2),
      Cell.Int32(1),
    )
  }

  it should "keep a sort with a key the window does not order by" in {
    val query =
      "select k, p, lag(d) over (order by k) as prev from t order by k, p"
    Sql.explain(query, tables) should include("WideSort")
  }

  it should "keep a sort when the window is partitioned" in {
    val query =
      "select k, lag(d) over (partition by p order by k) as prev from t order by k"
    Sql.explain(query, tables) should include("WideSort")
    firstCells(rows(query)) shouldBe Vector(
      Cell.Int32(1),
      Cell.Int32(2),
      Cell.Int32(3),
      Cell.Int32(4),
      Cell.Int32(5),
    )
  }
