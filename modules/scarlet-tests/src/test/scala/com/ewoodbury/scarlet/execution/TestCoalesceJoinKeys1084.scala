package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1084: COALESCE and expressions as join keys. Plain column keys agree with DuckDB,
 * including null keys and LEFT joins. Every computed key (COALESCE, arithmetic, division, CAST,
 * `IS NOT DISTINCT FROM`) is refused in lead-owned `SqlFrom`; DuckDB's expected rows are recorded
 * in the assignment Results.
 */
final class TestCoalesceJoinKeys1084 extends AnyFlatSpec with SqlQueryCheck:

  private val l: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("a", Array(1, 0, 3, 0), Array(true, false, true, false)),
      WideInput.ints("b", Array(1, 2, 3, 4)),
      WideInput.ints("x", Array(10, 20, 30, 40)),
    ),
    1,
  )

  private val r: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(WideInput.ints("k", Array(1, 2, 3)), WideInput.ints("v", Array(100, 200, 300))),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("l" -> l, "r" -> r)

  "plain column join keys" should "agree with DuckDB, including null keys" in {
    agreePaths(
      "select l.x, r.v from l join r on l.a = r.k order by l.x",
      List(Vector(Cell.Int32(10), Cell.Int32(100)), Vector(Cell.Int32(30), Cell.Int32(300))),
      input,
    )
    agreePaths(
      "select l.x, r.v from l left join r on l.a = r.k order by l.x",
      List(
        Vector(Cell.Int32(10), Cell.Int32(100)),
        Vector(Cell.Int32(20), Cell.Null),
        Vector(Cell.Int32(30), Cell.Int32(300)),
        Vector(Cell.Int32(40), Cell.Null),
      ),
      input,
    )
  }

  it should "refuse computed join keys" in {
    refused(
      "select l.x, r.v from l join r on coalesce(l.a, l.b) = r.k order by l.x",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select l.x, r.v from l left join r on coalesce(l.a, l.b) = r.k order by l.x",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select l.x, r.v from l join r on l.b + 0 = r.k order by l.x",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select l.x, r.v from l join r on l.x / 10 = r.k order by l.x",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select l.x, r.v from l join r on cast(l.b as bigint) = r.k order by l.x",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select l.x, r.v from l join r on l.a is not distinct from r.k order by l.x",
      "JOIN is not supported",
      input,
    )
    refused(
      "select l.x, count(*) from l join r on coalesce(l.a, l.b) = r.k group by l.x order by l.x",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select l.x, r.v from l join r on l.b = r.k + 0 order by l.x",
      "that SQL syntax is not supported",
      input,
    )
  }
