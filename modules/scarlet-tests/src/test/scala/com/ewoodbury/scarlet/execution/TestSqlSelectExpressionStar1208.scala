package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1208: a plain star beside other select items. `SqlConvert.project` expands each plain
 * star in place over the input schema, keeping the written order and deduplicating repeated
 * ordinals. EXCEPT, qualified stars, and REPLACE keep refusing by name. An inner join's wide
 * output schema dedupes the right equi-key, so a star after an inner join drops it, exactly like a
 * bare star does; the LEFT JOIN form agrees with DuckDB.
 */
final class TestSqlSelectExpressionStar1208 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3)),
      WideInput.ints("v", Array(10, 20, 30)),
    ),
    1,
  )
  private val te: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty[Int]),
      WideInput.ints("v", Array.empty[Int]),
    ),
    1,
  )
  private val l: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3)),
      WideInput.ints("k", Array(1, 2, 99)),
      WideInput.ints("lv", Array(10, 20, 30)),
    ),
    1,
  )
  private val r: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1, 2)),
      WideInput.ints("rv", Array(100, 200)),
    ),
    1,
  )
  private val big: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.tabulate(200000)(i => i)),
      WideInput.ints("v", Array.tabulate(200000)(i => i % 7)),
    ),
    1,
  )
  private val input: Map[String, Dataset[Row]] =
    Map("t" -> t, "te" -> te, "l" -> l, "r" -> r, "big" -> big)

  "a star beside other select items" should "agree with DuckDB in the written order" in {
    agreePaths(
      "select id + 1 as next, * from t order by 1",
      List(
        Vector(Cell.Int32(2), Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(3), Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(4), Cell.Int32(3), Cell.Int32(30)),
      ),
      input,
    )
    agreePaths(
      "select *, id from t order by 1",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Int32(30), Cell.Int32(3)),
      ),
      input,
    )
    agreePaths(
      "select id, *, v from t order by 1",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(10), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(2), Cell.Int32(20), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(3), Cell.Int32(30), Cell.Int32(30)),
      ),
      input,
    )
    agreePaths(
      "select *, v + 1 as w from t order by 1",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(11)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(21)),
        Vector(Cell.Int32(3), Cell.Int32(30), Cell.Int32(31)),
      ),
      input,
    )
    agreePaths(
      "select id, id, * from t order by 1",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(2), Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(3), Cell.Int32(3), Cell.Int32(30)),
      ),
      input,
    )
    agreePaths(
      "select id, * from te order by 1",
      List.empty,
      input,
    )
    agreePaths(
      "select id, * from big order by 1 limit 3",
      List(
        Vector(Cell.Int32(0), Cell.Int32(0), Cell.Int32(0)),
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(2), Cell.Int32(2)),
      ),
      input,
    )
  }

  it should "agree with DuckDB over a LEFT JOIN, keeping both key columns" in {
    agreePaths(
      "select * from l left join r on l.k = r.k order by 1",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(10), Cell.Int32(1), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Int32(2), Cell.Int32(20), Cell.Int32(2), Cell.Int32(200)),
        Vector(Cell.Int32(3), Cell.Int32(99), Cell.Int32(30), Cell.Null, Cell.Null),
      ),
      input,
    )
  }

  it should "match bare star behavior over an inner join" in {
    // The inner-join wide output schema dedupes the right equi-key, so the star drops r.k;
    // pinned with samePaths rather than agreePaths. DuckDB keeps it.
    val (rows, _) = samePaths("select l.id, * from l join r on l.k = r.k order by 1", input)
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(1), Cell.Int32(10), Cell.Int32(100)),
      Vector(Cell.Int32(2), Cell.Int32(2), Cell.Int32(2), Cell.Int32(20), Cell.Int32(200)),
    )
  }

  it should "keep refusing EXCEPT, qualified stars, and REPLACE by name" in {
    refused("select * except (v) from t order by 1", "a star is not supported", input)
    refused("select t.* from t order by 1", "a qualified star", input)
    refused("select * replace (v + 1 as v) from t order by 1", "a star is not supported", input)
  }
