package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1597 part 4: `string_agg` with `ORDER BY` inside, ascending, descending, another
 * column, NULLS FIRST/LAST, optional separator, NULL values, empty strings, all-NULL groups,
 * seeds, `FILTER`, `HAVING`, hidden HAVING aggregates, and more than one batch.
 */
final class TestStringAgg1597 extends AnyFlatSpec with Matchers with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = table(2)(
    WideInput.nullableStrings(
      "g",
      Array("a", "a", "a", "a", "b", "b", "b", "c", "c", "", ""),
      Array(true, true, true, true, true, true, true, true, true, false, false),
    ),
    WideInput.ints("seq", Array.tabulate(11)(identity)),
    WideInput.ints("id", Array(1, 2, 3, 4, 1, 2, 3, 1, 2, 1, 2)),
    WideInput.nullableStrings(
      "v",
      Array("b", "a", "", "c", "x", "", "y", "", "", "p", "q"),
      Array(true, true, false, true, true, true, true, false, false, true, true),
    ),
    WideInput.nullableInts(
      "k",
      Array(20, 10, 30, 0, 1, 2, 3, 1, 2, 5, 6),
      Array(true, true, true, false, true, true, true, true, true, true, true),
    ),
    WideInput.nullableStrings(
      "s",
      Array("m", "z", "a", "b", "q", "p", "r", "", "", "a", "b"),
      Array(true, true, true, true, true, true, true, false, false, true, true),
    ),
  )

  private val grouped: List[Vector[Cell]] =
    List(
      Vector(Cell.Utf8("a"), Cell.Utf8("b,a,c")),
      Vector(Cell.Utf8("b"), Cell.Utf8("x,,y")),
      Vector(Cell.Utf8("c"), Cell.Null),
      Vector(Cell.Null, Cell.Utf8("p,q")),
    )

  "string_agg" should "order by another column, ascending and descending" in {
    val _ = agreePaths(
      "select g, string_agg(v, ',' order by id) from t group by g order by g",
      grouped,
      input,
    )
    val _ = agreePaths(
      "select g, string_agg(v, ',' order by id desc) from t group by g order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Utf8("c,a,b")),
        Vector(Cell.Utf8("b"), Cell.Utf8("y,,x")),
        Vector(Cell.Utf8("c"), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("q,p")),
      ),
      input,
    )
    val _ = agreePaths(
      "select g, string_agg(v, ',' order by k) from t group by g order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Utf8("a,b,c")),
        Vector(Cell.Utf8("b"), Cell.Utf8("x,,y")),
        Vector(Cell.Utf8("c"), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("p,q")),
      ),
      input,
    )
    val _ = agreePaths(
      "select g, string_agg(v, ',' order by k desc) from t group by g order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Utf8("b,a,c")),
        Vector(Cell.Utf8("b"), Cell.Utf8("y,,x")),
        Vector(Cell.Utf8("c"), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("q,p")),
      ),
      input,
    )
    val _ = agreePaths(
      "select g, string_agg(v, ',' order by s) from t group by g order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Utf8("c,b,a")),
        Vector(Cell.Utf8("b"), Cell.Utf8(",x,y")),
        Vector(Cell.Utf8("c"), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("p,q")),
      ),
      input,
    )
    val _ = agreePaths(
      "select g, string_agg(v, ',' order by s desc) from t group by g order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Utf8("a,b,c")),
        Vector(Cell.Utf8("b"), Cell.Utf8("y,x,")),
        Vector(Cell.Utf8("c"), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("q,p")),
      ),
      input,
    )
  }

  "string_agg" should "order by its value and respect NULLS FIRST and NULLS LAST" in {
    val _ = agreePaths(
      "select g, string_agg(v, ',' order by v) from t group by g order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Utf8("a,b,c")),
        Vector(Cell.Utf8("b"), Cell.Utf8(",x,y")),
        Vector(Cell.Utf8("c"), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("p,q")),
      ),
      input,
    )
    val _ = agreePaths(
      "select g, string_agg(v, ',' order by v desc) from t group by g order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Utf8("c,b,a")),
        Vector(Cell.Utf8("b"), Cell.Utf8("y,x,")),
        Vector(Cell.Utf8("c"), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("q,p")),
      ),
      input,
    )
    val _ = agreePaths(
      "select g, string_agg(v, ',' order by k nulls first) from t group by g order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Utf8("c,a,b")),
        Vector(Cell.Utf8("b"), Cell.Utf8("x,,y")),
        Vector(Cell.Utf8("c"), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("p,q")),
      ),
      input,
    )
    val _ = agreePaths(
      "select g, string_agg(v, ',' order by k desc nulls first) from t group by g order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Utf8("c,b,a")),
        Vector(Cell.Utf8("b"), Cell.Utf8("y,,x")),
        Vector(Cell.Utf8("c"), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("q,p")),
      ),
      input,
    )
  }

  "string_agg" should "use the default separator, an empty separator, and a NULL separator" in {
    val _ = agreePaths(
      "select g, string_agg(v) from t group by g order by g",
      grouped,
      input,
    )
    val _ = agreePaths(
      "select g, string_agg(v, '') from t group by g order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Utf8("bac")),
        Vector(Cell.Utf8("b"), Cell.Utf8("xy")),
        Vector(Cell.Utf8("c"), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("pq")),
      ),
      input,
    )
    val _ = agreePaths(
      "select g, string_agg(v, null) from t group by g order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Null),
        Vector(Cell.Utf8("b"), Cell.Null),
        Vector(Cell.Utf8("c"), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
      input,
    )
  }

  "string_agg" should "agree with DuckDB on FILTER, HAVING, and plain order" in {
    val _ = agreePaths(
      """select g, string_agg(v, ',' order by id) filter (where k >= 10)
        |from t group by g order by g""".stripMargin,
      List(
        Vector(Cell.Utf8("a"), Cell.Utf8("b,a")),
        Vector(Cell.Utf8("b"), Cell.Null),
        Vector(Cell.Utf8("c"), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      """select g, string_agg(v, ',' order by id) as s
        |from t group by g having string_agg(v, ',' order by id) <> 'x' order by g""".stripMargin,
      List(
        Vector(Cell.Utf8("a"), Cell.Utf8("b,a,c")),
        Vector(Cell.Utf8("b"), Cell.Utf8("x,,y")),
        Vector(Cell.Null, Cell.Utf8("p,q")),
      ),
      input,
    )
    val _ = agreePaths(
      """select g, count(*) from t group by g
        |having string_agg(v, ',' order by id) = 'b,a,c' order by g""".stripMargin,
      List(Vector(Cell.Utf8("a"), Cell.Int64(4L))),
      input,
    )
    val _ = agreePaths(
      "select g, listagg(v, ',' order by id) from t group by g order by g",
      grouped,
      input,
    )
    val _ = agreePaths(
      "select g, string_agg(v, ',') from t group by g order by g",
      grouped,
      input,
    )
  }

  "string_agg" should "answer empty input and all-NULL groups" in {
    val _ = agreePaths(
      "select string_agg(v, ',') from t where 1 = 0",
      List(Vector(Cell.Null)),
      input,
    )
    val _ = agreePaths(
      "select g, string_agg(v, ',') from t where 1 = 0 group by g order by g",
      List.empty,
      input,
    )
    val _ = agreePaths(
      "select g, string_agg(v, ',' order by id) from t group by g having count(*) = 2 order by g",
      List(
        Vector(Cell.Utf8("c"), Cell.Null),
        Vector(Cell.Null, Cell.Utf8("p,q")),
      ),
      input,
    )
  }

  "string_agg" should "keep values in order over more than one batch" in {
    val rows = 12000
    val big = DatasetPlans.ofColumns(
      Vector(
        WideInput.strings("g", Array.tabulate(rows)(r => s"g${r % 4}")),
        WideInput.ints("seq", Array.tabulate(rows)(identity)),
        WideInput.nullableStrings(
          "v",
          Array.tabulate(rows)(r => s"v${r % 10}"),
          Array.tabulate(rows)(r => r % 13 != 0),
        ),
      ),
      4,
    )
    val expected = (0 until 4).map { group =>
      val text = (group until rows by 4)
        .filter(r => r % 13 != 0)
        .map(r => s"v${r % 10}")
        .mkString(",")
      Vector[Cell](Cell.Utf8(s"g$group"), Cell.Utf8(text))
    }.toList
    val _ = agreePaths(
      "select g, string_agg(v, ',' order by seq) from t group by g order by g",
      expected,
      Map("t" -> big),
    )
    val _ = agreePaths(
      "select string_agg(v, ',' order by seq desc) from t",
      List(
        Vector(
          Cell.Utf8(
            (rows - 1 to 0 by -1)
              .filter(r => r % 13 != 0)
              .map(r => s"v${r % 10}")
              .mkString(","),
          ),
        ),
      ),
      Map("t" -> big),
    )
  }

  "string_agg" should "refuse a non-constant separator, DISTINCT, and a non-text value" in {
    refused("select string_agg(v, k) from t", "string_agg separator is not supported", input)
    refused("select string_agg(distinct v, ',') from t", "string_agg", input)
    refused("select string_agg(k, ',') from t", "string_agg of", input)
  }
