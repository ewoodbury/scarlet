package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1166: three- and four-table joins mixing inner and left joins, filters on each side,
 * NULL and duplicate keys, and aggregates on top. Every query runs through
 * [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle).
 *
 * Fixtures: `a(id, k)`: (1,1),(2,2),(3,3),(4,NULL),(5,2); `b(k, v)`: (1,10),(2,20),(2,25),
 * (3,30),(NULL,99); `c(k, w)`: (1,100),(2,200),(4,400); `d(k, x)`: (1,7),(3,9); `e(k, v)`: empty;
 * `big(id, k)`: 131,073 rows with `k = (id % 10) + 1`; `small(k, v)`: (1,10),(2,20),(3,30).
 */
final class TestMultiWayJoins1166 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5)),
        WideInput.nullableInts("k", Array(1, 2, 3, 0, 2), Array(true, true, true, false, true)),
      ),
      1,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 2, 2, 3, 0), Array(true, true, true, true, false)),
        WideInput.ints("v", Array(10, 20, 25, 30, 99)),
      ),
      1,
    ),
    "c" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 2, 4)), WideInput.ints("w", Array(100, 200, 400))),
      1,
    ),
    "d" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 3)), WideInput.ints("x", Array(7, 9))),
      1,
    ),
    "e" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array.emptyIntArray), WideInput.ints("v", Array.emptyIntArray)),
      1,
    ),
    "big" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.tabulate(131073)(index => index + 1)),
        WideInput.ints("k", Array.tabulate(131073)(index => (index % 10) + 1)),
      ),
      1,
    ),
    "small" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 2, 3)), WideInput.ints("v", Array(10, 20, 30))),
      1,
    ),
  )

  private def agree(sql: String, rows: List[Vector[Cell]]): Unit = agreePaths(sql, rows, input)

  private def triples(sql: String, values: List[(Int, Int, Int)]): Unit =
    agree(sql, values.map((a, b, c) => Vector(Cell.Int32(a), Cell.Int32(b), Cell.Int32(c))))

  "a three-way inner join" should "fan out on duplicate keys" in {
    triples(
      "select a.id, b.v, c.w from a join b on a.k = b.k join c on b.k = c.k order by a.id, b.v",
      List((1, 10, 100), (2, 20, 200), (2, 25, 200), (5, 20, 200), (5, 25, 200)),
    )
  }

  "a left join then an inner join" should "drop rows with no left match" in {
    triples(
      "select a.id, b.v, c.w from a left join b on a.k = b.k join c on b.k = c.k order by a.id, b.v",
      List((1, 10, 100), (2, 20, 200), (2, 25, 200), (5, 20, 200), (5, 25, 200)),
    )
  }

  "an inner join then a left join" should "keep rows with no right match" in {
    agree(
      "select a.id, b.v, c.w from a join b on a.k = b.k left join c on b.k = c.k order by a.id, b.v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(200)),
        Vector(Cell.Int32(2), Cell.Int32(25), Cell.Int32(200)),
        Vector(Cell.Int32(3), Cell.Int32(30), Cell.Null),
        Vector(Cell.Int32(5), Cell.Int32(20), Cell.Int32(200)),
        Vector(Cell.Int32(5), Cell.Int32(25), Cell.Int32(200)),
      ),
    )
  }

  "a four-way inner join" should "keep only rows matching every table" in {
    agree(
      "select a.id, b.v, c.w, d.x from a join b on a.k = b.k join c on b.k = c.k join d on c.k = d.k order by a.id, b.v",
      List(Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100), Cell.Int32(7))),
    )
  }

  "a four-way join with left joins" should "keep rows through every stage" in {
    agree(
      "select a.id, b.v, c.w, d.x from a join b on a.k = b.k left join c on b.k = c.k left join d on c.k = d.k order by a.id, b.v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100), Cell.Int32(7)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(200), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int32(25), Cell.Int32(200), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(30), Cell.Null, Cell.Null),
        Vector(Cell.Int32(5), Cell.Int32(20), Cell.Int32(200), Cell.Null),
        Vector(Cell.Int32(5), Cell.Int32(25), Cell.Int32(200), Cell.Null),
      ),
    )
  }

  "a filter on the middle table" should "narrow the chain" in {
    triples(
      "select a.id, b.v, c.w from a join b on a.k = b.k join c on b.k = c.k where b.v > 20 and c.w < 300 order by a.id",
      List((2, 25, 200), (5, 25, 200)),
    )
  }

  "a filter on the leftmost table" should "narrow the chain" in {
    triples(
      "select a.id, b.v, c.w from a join b on a.k = b.k join c on b.k = c.k where a.id <> 2 order by a.id, b.v",
      List((1, 10, 100), (5, 20, 200), (5, 25, 200)),
    )
  }

  "a count per left row" should "show the duplicate fan-out" in {
    agree(
      "select a.id, count(*) from a join b on a.k = b.k group by a.id order by a.id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(2), Cell.Int64(2L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Int32(5), Cell.Int64(2L)),
      ),
    )
  }

  "a non-null count per left row" should "count zero for the null key" in {
    agree(
      "select a.id, count(b.v) from a left join b on a.k = b.k group by a.id order by a.id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(2), Cell.Int64(2L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Int32(4), Cell.Int64(0L)),
        Vector(Cell.Int32(5), Cell.Int64(2L)),
      ),
    )
  }

  "a sum over a four-way chain" should "add the fan-out" in {
    agree(
      "select b.k, sum(b.v) from a join b on a.k = b.k join c on b.k = c.k group by b.k order by b.k",
      List(Vector(Cell.Int32(1), Cell.Int64(10L)), Vector(Cell.Int32(2), Cell.Int64(90L))),
    )
  }

  "a left join against an empty table" should "keep every left row" in {
    agree(
      "select a.id, e.v from a left join e on a.k = e.k order by a.id",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
  }

  "a filter on the last table" should "narrow the chain" in {
    agree(
      "select a.id, d.x from a join b on a.k = b.k join d on b.k = d.k where d.x > 7 order by a.id",
      List(Vector(Cell.Int32(3), Cell.Int32(9))),
    )
  }

  "an inner join on a left-joined column" should "drop null-extended rows" in {
    agree(
      "select a.id, b.v, d.x from a left join b on a.k = b.k join d on b.k = d.k order by a.id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(7)),
        Vector(Cell.Int32(3), Cell.Int32(30), Cell.Int32(9)),
      ),
    )
  }

  "a count per key over 131073 rows" should "count the matches" in {
    agree(
      "select big.k, count(*) from big join small on big.k = small.k group by big.k order by big.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(13108L)),
        Vector(Cell.Int32(2), Cell.Int64(13108L)),
        Vector(Cell.Int32(3), Cell.Int64(13108L)),
      ),
    )
  }

  "a left count per key over 131073 rows" should "count the unmatched rows as null" in {
    agree(
      "select small.k, count(*) from big left join small on big.k = small.k group by small.k order by small.k nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int64(13108L)),
        Vector(Cell.Int32(2), Cell.Int64(13108L)),
        Vector(Cell.Int32(3), Cell.Int64(13108L)),
        Vector(Cell.Null, Cell.Int64(91749L)),
      ),
    )
  }
