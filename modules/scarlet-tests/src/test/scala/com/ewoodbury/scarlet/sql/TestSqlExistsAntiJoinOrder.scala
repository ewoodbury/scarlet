package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.Sql

/**
 * Q21-shaped `EXISTS` + `NOT EXISTS` over one inner table. The anti-join is applied before the
 * semi-join, so the anti-join's null-key union branch duplicates only the base frame, not the
 * semi-join chain: the bound plan has one Union, eight Join mentions (four join nodes, each
 * printed with its key lines), and no Join below the Union.
 */
class TestSqlExistsAntiJoinOrder extends AnyFlatSpec with Matchers:

  private val orders: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("o_orderkey", Array(1, 2, 3, 4)),
      WideInput.strings("o_orderstatus", Array("F", "F", "O", "F")),
      WideInput.ints("o_shippriority", Array(0, 0, 0, 0)),
    ),
    1,
  )

  private val lineitem: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("l_orderkey", Array(1, 1, 2, 4)),
      WideInput.ints("l_commitdate", Array(10, 20, 10, 10)),
      WideInput.ints("l_receiptdate", Array(11, 19, 9, 12)),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] = Map("orders" -> orders, "lineitem" -> lineitem)

  private val q21 =
    """SELECT o.o_orderkey FROM orders o WHERE o.o_orderstatus = 'F' AND o.o_shippriority = 0
      |AND EXISTS (SELECT * FROM lineitem l1 WHERE l1.l_orderkey = o.o_orderkey
      |  AND l1.l_receiptdate > l1.l_commitdate)
      |AND NOT EXISTS (SELECT * FROM lineitem l2 WHERE l2.l_orderkey = o.o_orderkey
      |  AND l2.l_receiptdate <= l2.l_commitdate) ORDER BY o.o_orderkey""".stripMargin

  "EXISTS + NOT EXISTS" should "return the Q21 rows" in {
    Sql.run(q21, tables) match
      case QueryResult.Rows(rows) =>
        rows.collect().map(row => row.cells.headOption).toList shouldBe
          List(Some(com.ewoodbury.scarlet.core.Cell.Int32(4)))
      case other => fail(s"expected rows, got $other")
  }

  it should "keep the anti-join union below the semi-join in the bound plan" in {
    val full = Sql.explain(q21, tables)
    val plan = full.take(full.indexOf("WideProject"))
    // The anti-join runs first: the single Union is over the base frame, and the semi-join
    // sits above it. A Join below the Union would mean the union duplicates a join chain.
    val unionAt = plan.indexOf("Union")
    unionAt should be >= 0
    val belowUnion = plan.substring(unionAt)
    // Only the anti-join itself sits below the Union; before the reorder the semi-join
    // chain was duplicated below it (two Join nodes under the Union).
    belowUnion.linesIterator.count(_.trim == "Join") shouldBe 1
    plan.split("Join").length - 1 should be <= 8
    plan.split("Scan").length - 1 should be <= 8
  }
