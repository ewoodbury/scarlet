package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.{SqlBatch, SqlQueryCheck}

/**
 * SQL window functions, `SELECT DISTINCT`, and set operations over Decimal columns, with
 * Decimal(9,2) and Decimal(18,4) fixtures built from three and two partitions.
 *
 * Every query checks optimize on, optimize off, and the row path; DuckDB is the oracle where its
 * decimal semantics match Scarlet's. Expected rows pin exact values, precision, and scale. Ties on
 * equal decimal values share `rank` and `dense_rank`; null partition keys form one group and null
 * order keys sort last in both directions. `sum` returns Decimal(18, scale), `avg` returns
 * Float64, and `lag`, `lead`, `first_value`, and `last_value` keep the source kind.
 */
class TestSqlDecimalWindowDistinctSet extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private final case class DecimalFixture(
      name: String,
      precision: Int,
      scale: Int,
      v1: Long,
      v2: Long,
      v3: Long,
      v4: Long,
      extra: Long,
      table: Dataset[Row],
      moreTable: Dataset[Row],
  ):
    def src(unscaled: Long): Cell = Cell.Decimal(precision, scale, unscaled)

    def sumCell(unscaled: Long): Cell = Cell.Decimal(18, scale, unscaled)

    def tables: Map[String, Dataset[Row]] =
      Map("d" -> table, "more" -> moreTable)

  private def fixture(
      name: String,
      precision: Int,
      scale: Int,
      v1: Long,
      v2: Long,
      v3: Long,
      v4: Long,
      extra: Long,
  ): DecimalFixture =
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
        WideInput.nullableStrings(
          "grp",
          Array("a", "a", "a", "b", "", "b"),
          Array(true, true, true, true, false, true),
        ),
        WideInput.ints("k", Array(1, 2, 3, 1, 2, 2)),
        WideInput.nullableDecimals(
          "v",
          precision,
          scale,
          Array(v1, v2, v3, v4, 0L, 0L),
          Array(true, true, true, true, false, false),
        ),
      ),
      3,
    )
    val moreTable = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableDecimals(
          "v",
          precision,
          scale,
          Array(v1, v3, extra, 0L),
          Array(true, true, true, false),
        ),
      ),
      2,
    )
    DecimalFixture(name, precision, scale, v1, v2, v3, v4, extra, table, moreTable)

  private val dec9 = fixture("Decimal(9,2)", 9, 2, 150L, 150L, -75L, 250L, 500L)

  private val dec18 =
    fixture("Decimal(18,4)", 18, 4, 10000L, 10000L, -5000L, 27500L, 30000L)

  private val fixtures: Vector[DecimalFixture] = Vector(dec9, dec18)

  private def checked(
      f: DecimalFixture,
      sql: String,
      expected: List[Vector[Cell]],
      oracle: Boolean = true,
      input: Option[Map[String, Dataset[Row]]] = None,
  ): Unit =
    withClue(f.name) {
      val tables = input.getOrElse(f.tables)
      val (rows, _) =
        if oracle then duckPaths(sql, tables) else samePaths(sql, tables)
      rows shouldBe expected
    }

  private def cellRows(f: DecimalFixture, values: Vector[Long]): List[Vector[Cell]] =
    values.toList.map(value => Vector(f.src(value)))

  private def ranked(expected: List[(Int, Long, Long)]): List[Vector[Cell]] =
    expected.map { (id, rk, dk) =>
      Vector(Cell.Int32(id), Cell.Int64(rk), Cell.Int64(dk))
    }

  "decimal ranking windows" should "rank ties and place null keys last in both directions" in {
    fixtures.foreach { f =>
      checked(
        f,
        "select id, rank() over (order by v) as rk, dense_rank() over (order by v) as dk " +
          "from d order by id",
        ranked(
          List(
            (1, 2L, 2L),
            (2, 2L, 2L),
            (3, 1L, 1L),
            (4, 4L, 3L),
            (5, 5L, 4L),
            (6, 5L, 4L),
          ),
        ),
      )
      checked(
        f,
        "select id, rank() over (order by v desc) as rk, " +
          "dense_rank() over (order by v desc) as dk from d order by id",
        ranked(
          List(
            (1, 2L, 2L),
            (2, 2L, 2L),
            (3, 4L, 3L),
            (4, 1L, 1L),
            (5, 5L, 4L),
            (6, 5L, 4L),
          ),
        ),
      )
      checked(
        f,
        "select id, row_number() over (order by v, id) as rn from d order by id",
        List(
          Vector(Cell.Int32(1), Cell.Int64(2)),
          Vector(Cell.Int32(2), Cell.Int64(3)),
          Vector(Cell.Int32(3), Cell.Int64(1)),
          Vector(Cell.Int32(4), Cell.Int64(4)),
          Vector(Cell.Int32(5), Cell.Int64(5)),
          Vector(Cell.Int32(6), Cell.Int64(6)),
        ),
      )
      checked(
        f,
        "select id, row_number() over (order by v desc, id) as rn from d order by id",
        List(
          Vector(Cell.Int32(1), Cell.Int64(2)),
          Vector(Cell.Int32(2), Cell.Int64(3)),
          Vector(Cell.Int32(3), Cell.Int64(4)),
          Vector(Cell.Int32(4), Cell.Int64(1)),
          Vector(Cell.Int32(5), Cell.Int64(5)),
          Vector(Cell.Int32(6), Cell.Int64(6)),
        ),
      )
      checked(
        f,
        "select id, rank() over (partition by grp order by v) as rk, " +
          "dense_rank() over (partition by grp order by v) as dk, " +
          "row_number() over (partition by grp order by v, id) as rn from d order by id",
        List(
          Vector(Cell.Int32(1), Cell.Int64(2), Cell.Int64(2), Cell.Int64(2)),
          Vector(Cell.Int32(2), Cell.Int64(2), Cell.Int64(2), Cell.Int64(3)),
          Vector(Cell.Int32(3), Cell.Int64(1), Cell.Int64(1), Cell.Int64(1)),
          Vector(Cell.Int32(4), Cell.Int64(1), Cell.Int64(1), Cell.Int64(1)),
          Vector(Cell.Int32(5), Cell.Int64(1), Cell.Int64(1), Cell.Int64(1)),
          Vector(Cell.Int32(6), Cell.Int64(2), Cell.Int64(2), Cell.Int64(2)),
        ),
      )
      checked(
        f,
        "select id, row_number() over (partition by v order by id) as rn from d order by id",
        List(
          Vector(Cell.Int32(1), Cell.Int64(1)),
          Vector(Cell.Int32(2), Cell.Int64(2)),
          Vector(Cell.Int32(3), Cell.Int64(1)),
          Vector(Cell.Int32(4), Cell.Int64(1)),
          Vector(Cell.Int32(5), Cell.Int64(1)),
          Vector(Cell.Int32(6), Cell.Int64(2)),
        ),
      )
      checked(
        f,
        "select id from d order by v, id",
        List(3, 1, 2, 4, 5, 6).map(id => Vector(Cell.Int32(id))),
      )
      checked(
        f,
        "select id from d order by v desc, id",
        List(4, 1, 2, 3, 5, 6).map(id => Vector(Cell.Int32(id))),
      )
    }
  }

  "decimal window aggregates" should "sum, average, and count at pinned scales" in {
    fixtures.foreach { f =>
      val firstTwo = f.v1 + f.v2
      val groupA = firstTwo + f.v3
      checked(
        f,
        "select id, sum(v) over (partition by grp order by k) as s from d order by id",
        List(
          Vector(Cell.Int32(1), f.sumCell(f.v1)),
          Vector(Cell.Int32(2), f.sumCell(firstTwo)),
          Vector(Cell.Int32(3), f.sumCell(groupA)),
          Vector(Cell.Int32(4), f.sumCell(f.v4)),
          Vector(Cell.Int32(5), Cell.Null),
          Vector(Cell.Int32(6), f.sumCell(f.v4)),
        ),
      )
      checked(
        f,
        "select id, avg(v) over (partition by grp order by k) as a from d order by id",
        List(
          Vector(Cell.Int32(1), avgCell(f, f.v1)),
          Vector(Cell.Int32(2), avgCell(f, f.v1, f.v2)),
          Vector(Cell.Int32(3), avgCell(f, f.v1, f.v2, f.v3)),
          Vector(Cell.Int32(4), avgCell(f, f.v4)),
          Vector(Cell.Int32(5), Cell.Null),
          Vector(Cell.Int32(6), avgCell(f, f.v4)),
        ),
      )
      checked(
        f,
        "select id, count(v) over (partition by grp) as cv, " +
          "count(*) over (partition by grp) as ca from d order by id",
        List(
          Vector(Cell.Int32(1), Cell.Int64(3), Cell.Int64(3)),
          Vector(Cell.Int32(2), Cell.Int64(3), Cell.Int64(3)),
          Vector(Cell.Int32(3), Cell.Int64(3), Cell.Int64(3)),
          Vector(Cell.Int32(4), Cell.Int64(1), Cell.Int64(2)),
          Vector(Cell.Int32(5), Cell.Int64(0), Cell.Int64(1)),
          Vector(Cell.Int32(6), Cell.Int64(1), Cell.Int64(2)),
        ),
      )
    }
  }

  private def avgCell(f: DecimalFixture, values: Long*): Cell =
    val quotient = java.math.BigDecimal
      .valueOf(values.sum, f.scale)
      .divide(
        java.math.BigDecimal.valueOf(values.size.toLong),
        java.math.MathContext.DECIMAL128,
      )
    Cell.Float64(quotient.doubleValue())

  "decimal window offsets" should "read lag, lead, first, and last with nulls and ignore nulls" in {
    fixtures.foreach { f =>
      checked(
        f,
        "select id, lag(v) over (order by id) as p, lead(v) over (order by id) as n " +
          "from d order by id",
        List(
          Vector(Cell.Int32(1), Cell.Null, f.src(f.v1)),
          Vector(Cell.Int32(2), f.src(f.v1), f.src(f.v3)),
          Vector(Cell.Int32(3), f.src(f.v1), f.src(f.v4)),
          Vector(Cell.Int32(4), f.src(f.v3), Cell.Null),
          Vector(Cell.Int32(5), f.src(f.v4), Cell.Null),
          Vector(Cell.Int32(6), Cell.Null, Cell.Null),
        ),
      )
      checked(
        f,
        "select id, lag(v, 2, 0) over (order by id) as p from d order by id",
        List(
          Vector(Cell.Int32(1), f.src(0L)),
          Vector(Cell.Int32(2), f.src(0L)),
          Vector(Cell.Int32(3), f.src(f.v1)),
          Vector(Cell.Int32(4), f.src(f.v2)),
          Vector(Cell.Int32(5), f.src(f.v3)),
          Vector(Cell.Int32(6), f.src(f.v4)),
        ),
      )
      checked(
        f,
        "select id, lag(v ignore nulls) over (order by id) as p, " +
          "lead(v ignore nulls) over (order by id) as n from d order by id",
        List(
          Vector(Cell.Int32(1), Cell.Null, f.src(f.v1)),
          Vector(Cell.Int32(2), f.src(f.v1), f.src(f.v3)),
          Vector(Cell.Int32(3), f.src(f.v1), f.src(f.v4)),
          Vector(Cell.Int32(4), f.src(f.v3), Cell.Null),
          Vector(Cell.Int32(5), f.src(f.v4), Cell.Null),
          Vector(Cell.Int32(6), f.src(f.v4), Cell.Null),
        ),
      )
      checked(
        f,
        "select id, first_value(v) over (order by id rows between unbounded preceding " +
          "and unbounded following) as fv, last_value(v) over (order by id rows between " +
          "unbounded preceding and unbounded following) as lv from d order by id",
        (1 to 6).toList.map(id => Vector(Cell.Int32(id), f.src(f.v1), Cell.Null)),
      )
      checked(
        f,
        "select id, first_value(v ignore nulls) over (order by id rows between unbounded " +
          "preceding and unbounded following) as fv, last_value(v ignore nulls) over " +
          "(order by id rows between unbounded preceding and unbounded following) as lv " +
          "from d order by id",
        (1 to 6).toList.map(id => Vector(Cell.Int32(id), f.src(f.v1), f.src(f.v4))),
      )
    }
  }

  "a decimal min or max window" should "preserve the decimal kind" in {
    fixtures.foreach { f =>
      checked(
        f,
        "select id, min(v) over (partition by grp) as mn, max(v) over (partition by grp) as mx " +
          "from d order by id",
        List(
          Vector(Cell.Int32(1), f.src(f.v3), f.src(f.v1)),
          Vector(Cell.Int32(2), f.src(f.v3), f.src(f.v1)),
          Vector(Cell.Int32(3), f.src(f.v3), f.src(f.v1)),
          Vector(Cell.Int32(4), f.src(f.v4), f.src(f.v4)),
          Vector(Cell.Int32(5), Cell.Null, Cell.Null),
          Vector(Cell.Int32(6), f.src(f.v4), f.src(f.v4)),
        ),
      )
      checked(
        f,
        "select id, min(v) over (order by id rows between 1 preceding and current row) as mn " +
          "from d order by id",
        List(
          Vector(Cell.Int32(1), f.src(f.v1)),
          Vector(Cell.Int32(2), f.src(f.v1)),
          Vector(Cell.Int32(3), f.src(f.v3)),
          Vector(Cell.Int32(4), f.src(f.v3)),
          Vector(Cell.Int32(5), f.src(f.v4)),
          Vector(Cell.Int32(6), Cell.Null),
        ),
      )
    }
  }

  "select distinct on a decimal column" should "keep one copy of each value and null" in {
    fixtures.foreach { f =>
      val sorted = Vector(f.v3, f.v1, f.v4)
      checked(
        f,
        "select distinct v from d order by v",
        cellRows(f, sorted) ++ List(Vector(Cell.Null)),
      )
      checked(
        f,
        "select distinct v from d order by v limit 2",
        cellRows(f, sorted.take(2)),
      )
      checked(
        f,
        "select distinct grp, v from d order by grp, v",
        List(
          Vector(Cell.Utf8("a"), f.src(f.v3)),
          Vector(Cell.Utf8("a"), f.src(f.v1)),
          Vector(Cell.Utf8("b"), f.src(f.v4)),
          Vector(Cell.Utf8("b"), Cell.Null),
          Vector(Cell.Null, Cell.Null),
        ),
      )
    }
  }

  "decimal set operations" should "keep duplicates, nulls, and negative values" in {
    fixtures.foreach { f =>
      checked(
        f,
        "select v from d union all select v from more order by v",
        cellRows(f, Vector(f.v3, f.v3, f.v1, f.v1, f.v1, f.v4, f.extra)) ++
          List.fill(3)(Vector(Cell.Null)),
      )
      checked(
        f,
        "select v from d union select v from more order by v",
        cellRows(f, Vector(f.v3, f.v1, f.v4, f.extra)) ++ List(Vector(Cell.Null)),
      )
      checked(
        f,
        "select v from d intersect select v from more order by v",
        cellRows(f, Vector(f.v3, f.v1)) ++ List(Vector(Cell.Null)),
      )
      checked(
        f,
        "select v from d except select v from more order by v",
        cellRows(f, Vector(f.v4)),
      )
    }
  }

  "decimal set operations with mismatched arms" should "widen to a common kind as DuckDB does" in {
    val scales = Map("d" -> dec9.table, "other" -> dec18.table)
    // Decimal(9,2) beside Decimal(18,4) widens to Decimal(18,4): the dec9 arm rescales by 100.
    def common(unscaled: Long): Cell = Cell.Decimal(18, 4, unscaled)
    checked(
      dec9,
      "select v from d union all select v from other order by v",
      Vector(-7500L, -5000L, 10000L, 10000L, 15000L, 15000L, 25000L, 27500L)
        .map(unscaled => Vector(common(unscaled)))
        .toList ++
        List.fill(4)(Vector(Cell.Null)),
      input = Some(scales),
    )
    checked(
      dec9,
      "select v from d union select v from other order by v",
      Vector(-7500L, -5000L, 10000L, 15000L, 25000L, 27500L)
        .map(unscaled => Vector(common(unscaled)))
        .toList ++
        List(Vector(Cell.Null)),
      input = Some(scales),
    )
    checked(
      dec9,
      "select v from d intersect select v from other order by v",
      List(Vector(Cell.Null)),
      input = Some(scales),
    )
    checked(
      dec9,
      "select v from d except select v from other order by v",
      Vector(-7500L, 15000L, 25000L).map(unscaled => Vector(common(unscaled))).toList,
      input = Some(scales),
    )
    // Decimal(9,2) beside an int widens the int to Decimal(12,2).
    def intDecimal(unscaled: Long): Cell = Cell.Decimal(12, 2, unscaled)
    checked(
      dec9,
      "select v from d union all select id from d order by v",
      Vector(-75L, 100L, 150L, 150L, 200L, 250L, 300L, 400L, 500L, 600L)
        .map(unscaled => Vector(intDecimal(unscaled)))
        .toList ++
        List.fill(2)(Vector(Cell.Null)),
    )
    checked(
      dec9,
      "select v from d union select id from d order by v",
      Vector(-75L, 100L, 150L, 200L, 250L, 300L, 400L, 500L, 600L)
        .map(unscaled => Vector(intDecimal(unscaled)))
        .toList ++
        List(Vector(Cell.Null)),
    )
  }

end TestSqlDecimalWindowDistinctSet
