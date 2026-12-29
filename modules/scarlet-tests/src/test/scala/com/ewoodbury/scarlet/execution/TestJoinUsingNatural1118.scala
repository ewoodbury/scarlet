package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1118: `JOIN ... USING (...)` and `NATURAL JOIN`. Equivalent `ON` joins agree with
 * DuckDB (null keys match nothing, duplicates fan out). Every USING / NATURAL form is refused in
 * lead-owned `SqlFrom` with `JOIN is not supported`; DuckDB's expected rows are recorded in the
 * assignment Results.
 */
final class TestJoinUsingNatural1118 extends AnyFlatSpec with SqlQueryCheck:

  private val l: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", Array(1, 2, 3, 0), Array(true, true, true, false)),
      WideInput.nullableInts("j", Array(1, 2, 1, 3), Array(true, true, true, true)),
      WideInput.ints("lv", Array(10, 20, 30, 40)),
    ),
    1,
  )

  private val r: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", Array(1, 2, 2, 0), Array(true, true, true, false)),
      WideInput.ints("j", Array(1, 2, 3, 4)),
      WideInput.ints("rv", Array(100, 200, 300, 400)),
    ),
    1,
  )

  private val lEmpty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", Array.empty[Int], Array.empty[Boolean]),
      WideInput.nullableInts("j", Array.empty[Int], Array.empty[Boolean]),
      WideInput.ints("lv", Array.empty[Int]),
    ),
    1,
  )

  private val rEmpty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", Array.empty[Int], Array.empty[Boolean]),
      WideInput.ints("j", Array.empty[Int]),
      WideInput.ints("rv", Array.empty[Int]),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] =
    Map("l" -> l, "r" -> r, "le" -> lEmpty, "re" -> rEmpty)

  "equivalent ON joins" should "agree with DuckDB" in {
    agreePaths(
      "select l.k, lv, rv from l join r on l.k = r.k order by l.k, lv, rv",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(200)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(300)),
      ),
      input,
    )
    agreePaths(
      "select l.k, lv, rv from l left join r on l.k = r.k order by l.k, lv, rv",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(200)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(300)),
        Vector(Cell.Int32(3), Cell.Int32(30), Cell.Null),
        Vector(Cell.Null, Cell.Int32(40), Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select l.k, count(*) from l join r on l.k = r.k group by l.k order by l.k",
      List(Vector(Cell.Int32(1), Cell.Int64(1)), Vector(Cell.Int32(2), Cell.Int64(2))),
      input,
    )
  }

  it should "agree on empty inputs" in {
    agreePaths("select l.k, lv, rv from l join re on l.k = re.k order by l.k", List.empty, input)
    agreePaths(
      "select l.k, lv, rv from l left join re on l.k = re.k order by l.k, lv",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(30), Cell.Null),
        Vector(Cell.Null, Cell.Int32(40), Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select le.k, lv, rv from le join r on le.k = r.k order by le.k",
      List.empty,
      input,
    )
  }

  "USING joins" should "be refused by name" in {
    refused(
      "select k, lv, rv from l join r using (k) order by k, lv",
      "JOIN is not supported",
      input,
    )
    refused(
      "select k, lv, rv from l left join r using (k) order by k, lv",
      "JOIN is not supported",
      input,
    )
    refused(
      "select k, j, lv, rv from l join r using (k, j) order by k, j",
      "JOIN is not supported",
      input,
    )
    refused("select * from l join r using (k) order by 1", "JOIN is not supported", input)
    refused("select k from l join r using (k) order by k", "JOIN is not supported", input)
    refused(
      "select k, count(*) from l join r using (k) group by k order by k",
      "JOIN is not supported",
      input,
    )
    refused(
      "select k, lv, rv from l join re using (k) order by k",
      "JOIN is not supported",
      input,
    )
  }

  "NATURAL joins" should "be refused by name" in {
    refused("select k, lv, rv from l natural join r order by k", "JOIN is not supported", input)
    refused(
      "select k, lv, rv from l natural left join r order by k",
      "JOIN is not supported",
      input,
    )
    refused("select * from l natural join r order by 1", "JOIN is not supported", input)
    refused(
      "select k, lv, rv from l natural join re order by k",
      "JOIN is not supported",
      input,
    )
  }
