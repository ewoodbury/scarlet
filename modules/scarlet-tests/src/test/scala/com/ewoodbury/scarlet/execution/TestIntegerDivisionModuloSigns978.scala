package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Signs in integer modulo (`%`, `mod`) over INT and BIGINT operands: both truncate toward zero, so
 * `%` keeps the sign of the dividend and never of the divisor. Constant expressions and per-row
 * operands agree. Every query runs through [[SqlQueryCheck.agreePaths]]: optimize on and off, the
 * row path, and the DuckDB oracle, with pinned expected rows.
 *
 * The `//` operator is not covered by a differential query: the parser reads `//` as a comment, so
 * `select a // 2 from sym` parses as `select a`. The refusal pins below record that; the
 * integer-division kind of `//` belongs to 898.
 */
class TestIntegerDivisionModuloSigns978 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "modulo by a positive literal" should "keep the sign of the dividend" in {
    agreePaths(
      "select a, a % 2 as r from sym order by a asc nulls last",
      List(
        Vector(Cell.Int32(-7), Cell.Int32(-1)),
        Vector(Cell.Int32(-6), Cell.Int32(0)),
        Vector(Cell.Int32(-5), Cell.Int32(-1)),
        Vector(Cell.Int32(-4), Cell.Int32(0)),
        Vector(Cell.Int32(-3), Cell.Int32(-1)),
        Vector(Cell.Int32(-2), Cell.Int32(0)),
        Vector(Cell.Int32(-1), Cell.Int32(-1)),
        Vector(Cell.Int32(0), Cell.Int32(0)),
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(0)),
        Vector(Cell.Int32(3), Cell.Int32(1)),
        Vector(Cell.Int32(4), Cell.Int32(0)),
        Vector(Cell.Int32(5), Cell.Int32(1)),
        Vector(Cell.Int32(6), Cell.Int32(0)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
      ),
      tables,
    )
  }

  "modulo by a negative literal" should "keep the sign of the dividend" in {
    agreePaths(
      "select a, a % -2 as r from sym order by a asc nulls last",
      List(
        Vector(Cell.Int32(-7), Cell.Int32(-1)),
        Vector(Cell.Int32(-6), Cell.Int32(0)),
        Vector(Cell.Int32(-5), Cell.Int32(-1)),
        Vector(Cell.Int32(-4), Cell.Int32(0)),
        Vector(Cell.Int32(-3), Cell.Int32(-1)),
        Vector(Cell.Int32(-2), Cell.Int32(0)),
        Vector(Cell.Int32(-1), Cell.Int32(-1)),
        Vector(Cell.Int32(0), Cell.Int32(0)),
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(0)),
        Vector(Cell.Int32(3), Cell.Int32(1)),
        Vector(Cell.Int32(4), Cell.Int32(0)),
        Vector(Cell.Int32(5), Cell.Int32(1)),
        Vector(Cell.Int32(6), Cell.Int32(0)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
      ),
      tables,
    )
  }

  "modulo by -3" should "keep the sign of the dividend" in {
    agreePaths(
      "select a, a % -3 as r from sym order by a asc nulls last",
      List(
        Vector(Cell.Int32(-7), Cell.Int32(-1)),
        Vector(Cell.Int32(-6), Cell.Int32(0)),
        Vector(Cell.Int32(-5), Cell.Int32(-2)),
        Vector(Cell.Int32(-4), Cell.Int32(-1)),
        Vector(Cell.Int32(-3), Cell.Int32(0)),
        Vector(Cell.Int32(-2), Cell.Int32(-2)),
        Vector(Cell.Int32(-1), Cell.Int32(-1)),
        Vector(Cell.Int32(0), Cell.Int32(0)),
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Int32(1)),
        Vector(Cell.Int32(5), Cell.Int32(2)),
        Vector(Cell.Int32(6), Cell.Int32(0)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
      ),
      tables,
    )
  }

  "modulo by 3" should "keep the sign of the dividend" in {
    agreePaths(
      "select a, a % 3 as r from sym order by a asc nulls last",
      List(
        Vector(Cell.Int32(-7), Cell.Int32(-1)),
        Vector(Cell.Int32(-6), Cell.Int32(0)),
        Vector(Cell.Int32(-5), Cell.Int32(-2)),
        Vector(Cell.Int32(-4), Cell.Int32(-1)),
        Vector(Cell.Int32(-3), Cell.Int32(0)),
        Vector(Cell.Int32(-2), Cell.Int32(-2)),
        Vector(Cell.Int32(-1), Cell.Int32(-1)),
        Vector(Cell.Int32(0), Cell.Int32(0)),
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Int32(1)),
        Vector(Cell.Int32(5), Cell.Int32(2)),
        Vector(Cell.Int32(6), Cell.Int32(0)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
      ),
      tables,
    )
  }

  "per-row modulo" should "use each row's divisor" in {
    agreePaths(
      "select a, d, a % d as r from pair order by a asc nulls last",
      List(
        Vector(Cell.Int32(-7), Cell.Int32(2), Cell.Int32(-1)),
        Vector(Cell.Int32(-6), Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(-5), Cell.Int32(-2), Cell.Int32(-1)),
        Vector(Cell.Int32(0), Cell.Int32(1), Cell.Int32(0)),
        Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(1)),
        Vector(Cell.Int32(5), Cell.Int32(2), Cell.Int32(1)),
        Vector(Cell.Int32(6), Cell.Int32(-3), Cell.Int32(0)),
        Vector(Cell.Int32(7), Cell.Int32(-2), Cell.Int32(1)),
      ),
      tables,
    )
  }

  "the mod function" should "match the % operator per row" in {
    agreePaths(
      "select a, d, mod(a, d) as r from pair order by a asc nulls last",
      List(
        Vector(Cell.Int32(-7), Cell.Int32(2), Cell.Int32(-1)),
        Vector(Cell.Int32(-6), Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(-5), Cell.Int32(-2), Cell.Int32(-1)),
        Vector(Cell.Int32(0), Cell.Int32(1), Cell.Int32(0)),
        Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(1)),
        Vector(Cell.Int32(5), Cell.Int32(2), Cell.Int32(1)),
        Vector(Cell.Int32(6), Cell.Int32(-3), Cell.Int32(0)),
        Vector(Cell.Int32(7), Cell.Int32(-2), Cell.Int32(1)),
      ),
      tables,
    )
    agreePaths(
      "select a, mod(a, -3) as r from sym order by a asc nulls last",
      List(
        Vector(Cell.Int32(-7), Cell.Int32(-1)),
        Vector(Cell.Int32(-6), Cell.Int32(0)),
        Vector(Cell.Int32(-5), Cell.Int32(-2)),
        Vector(Cell.Int32(-4), Cell.Int32(-1)),
        Vector(Cell.Int32(-3), Cell.Int32(0)),
        Vector(Cell.Int32(-2), Cell.Int32(-2)),
        Vector(Cell.Int32(-1), Cell.Int32(-1)),
        Vector(Cell.Int32(0), Cell.Int32(0)),
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Int32(1)),
        Vector(Cell.Int32(5), Cell.Int32(2)),
        Vector(Cell.Int32(6), Cell.Int32(0)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
      ),
      tables,
    )
  }

  "mixed int and long modulo" should "stay long and keep a null divisor null" in {
    agreePaths(
      "select a, b, a % b as r from mix order by a asc nulls last",
      List(
        Vector(Cell.Int32(-7), Cell.Int64(-7L), Cell.Int64(0L)),
        Vector(Cell.Int32(-2), Cell.Int64(-2L), Cell.Int64(0L)),
        Vector(Cell.Int32(0), Cell.Null, Cell.Null),
        Vector(Cell.Int32(3), Cell.Int64(-3L), Cell.Int64(0L)),
        Vector(Cell.Int32(5), Cell.Int64(5L), Cell.Int64(0L)),
        Vector(Cell.Int32(7), Cell.Int64(2L), Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "chained modulo" should "reduce left to right" in {
    agreePaths(
      "select a, a % 3 % 2 as r from sym order by a asc nulls last",
      List(
        Vector(Cell.Int32(-7), Cell.Int32(-1)),
        Vector(Cell.Int32(-6), Cell.Int32(0)),
        Vector(Cell.Int32(-5), Cell.Int32(0)),
        Vector(Cell.Int32(-4), Cell.Int32(-1)),
        Vector(Cell.Int32(-3), Cell.Int32(0)),
        Vector(Cell.Int32(-2), Cell.Int32(0)),
        Vector(Cell.Int32(-1), Cell.Int32(-1)),
        Vector(Cell.Int32(0), Cell.Int32(0)),
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(0)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Int32(1)),
        Vector(Cell.Int32(5), Cell.Int32(0)),
        Vector(Cell.Int32(6), Cell.Int32(0)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
      ),
      tables,
    )
  }

  "modulo in a where clause" should "filter on the remainder" in {
    agreePaths(
      "select a from sym where a % 3 = -1 order by a asc nulls last",
      List(Vector(Cell.Int32(-7)), Vector(Cell.Int32(-4)), Vector(Cell.Int32(-1))),
      tables,
    )
    agreePaths(
      "select a from sym where mod(a, 3) = 1 order by a asc nulls last",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(4)), Vector(Cell.Int32(7))),
      tables,
    )
    agreePaths(
      "select a from sym where a % 2 = 0 and a % 3 = 0 order by a asc nulls last",
      List(Vector(Cell.Int32(-6)), Vector(Cell.Int32(0)), Vector(Cell.Int32(6))),
      tables,
    )
  }

  "constant modulo" should "fold with the same signs" in {
    agreePaths(
      "select 7 % -2 as a, -7 % 2 as b, 7 % 2 as c, -7 % -2 as d, 6 % -3 as e, -6 % 3 as f from one",
      List(
        Vector(
          Cell.Int32(1),
          Cell.Int32(-1),
          Cell.Int32(1),
          Cell.Int32(-1),
          Cell.Int32(0),
          Cell.Int32(0),
        ),
      ),
      tables,
    )
  }

  "constant mod function" should "fold with the same signs" in {
    agreePaths(
      "select mod(-7, 2) as a, mod(7, -2) as b, mod(-7, -2) as c from one",
      List(Vector(Cell.Int32(-1), Cell.Int32(1), Cell.Int32(-1))),
      tables,
    )
  }

  "modulo over an empty input" should "stay empty" in {
    agreePaths(
      "select a, a % 2 as r from empty_a order by a asc nulls last",
      List.empty,
      tables,
    )
  }

  "modulo filtered by a null divisor" should "keep the decided remainders" in {
    agreePaths(
      "select a, a % b as r from mix where b is not null order by a asc nulls last",
      List(
        Vector(Cell.Int32(-7), Cell.Int64(0L)),
        Vector(Cell.Int32(-2), Cell.Int64(0L)),
        Vector(Cell.Int32(3), Cell.Int64(0L)),
        Vector(Cell.Int32(5), Cell.Int64(0L)),
        Vector(Cell.Int32(7), Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "the // operator" should "be refused, since the parser reads it as a comment" in {
    // `select a // 2 from sym` parses as `select a`, the rest of the line being a comment, so
    // the query loses its source and is refused. A by-name `//` refusal belongs to 898.
    refused(
      "select a, a // 2 as q from sym order by a asc nulls last",
      "is not supported",
      tables,
    )
    refused(
      "select a from sym where a // 2 = -2 order by a asc nulls last",
      "is not supported",
      tables,
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "sym" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("a", Array(-7, -6, -5, -4, -3, -2, -1, 0, 1, 2, 3, 4, 5, 6, 7))),
        1,
      ),
      "pair" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("a", Array(-7, 7, -6, 6, 5, -5, 0, 1)),
          WideInput.ints("d", Array(2, -2, 3, -3, 2, -2, 1, 2)),
        ),
        1,
      ),
      "mix" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("a", Array(-7, 3, 7, 0, 5, -2)),
          WideInput.nullableLongs(
            "b",
            Array(-7L, -3L, 2L, 0L, 5L, -2L),
            Array(true, true, true, false, true, true),
          ),
        ),
        1,
      ),
      "one" -> DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array(1))), 1),
      "empty_a" -> DatasetPlans.ofColumns(Vector(WideInput.ints("a", Array.empty[Int])), 1),
    )
