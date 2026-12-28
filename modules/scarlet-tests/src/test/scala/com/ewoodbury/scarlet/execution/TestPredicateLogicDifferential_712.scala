package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Differential suite for predicate logic against the DuckDB oracle: ILIKE, LIKE ... ESCAPE,
 * three-valued AND/OR/NOT with NULLs, COALESCE/NULLIF, and string predicates. Every query runs
 * through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and DuckDB on the same
 * tables. Cases where Scarlet refuses syntax DuckDB accepts are recorded as ignored tests.
 */
final class TestPredicateLogicDifferential_712
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "words" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(3),
              Cell.Int32(4),
              Cell.Int32(5),
              Cell.Int32(6),
            ),
          ),
          input(
            "w",
            ColumnKind.Utf8,
            Vector(
              Cell.Utf8("Apple"),
              Cell.Utf8("banana"),
              Cell.Utf8("Éclair"),
              Cell.Utf8(""),
              Cell.Null,
              Cell.Utf8("pad "),
            ),
          ),
        ),
        2,
      ),
      "nums" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3), Cell.Int32(4), Cell.Int32(5)),
          ),
          input(
            "a",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Null, Cell.Int32(4), Cell.Null),
          ),
          input(
            "b",
            ColumnKind.Int32,
            Vector(Cell.Null, Cell.Int32(2), Cell.Int32(3), Cell.Int32(4), Cell.Null),
          ),
          input(
            "d",
            ColumnKind.Decimal(6, 2),
            Vector(
              Cell.Decimal(6, 2, 125L),
              Cell.Decimal(6, 2, 250L),
              Cell.Null,
              Cell.Decimal(6, 2, 250L),
              Cell.Null,
            ),
          ),
        ),
        2,
      ),
      "pairs" -> DatasetPlans.ofColumns(
        Vector(
          input("k", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3))),
          input(
            "x",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Null, Cell.Int32(3)),
          ),
          input("y", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2), Cell.Null)),
        ),
        1,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "ILIKE" should "match mixed case, percent, underscore, and non-ASCII text" in {
    agree("select k from words where w ilike 'a%' order by k")
    agree("select k from words where w ilike '%A%' order by k")
    agree("select k from words where w ilike '_____' order by k")
    agree("select k from words where w ilike 'é%' order by k")
    agree("select k from words where w ilike 'BANANA' order by k")
  }

  it should "keep nulls unknown for NOT ILIKE" in {
    agree("select k from words where w not ilike 'a%' order by k")
    agree("select k, w not ilike 'A%' as ok from words order by k")
  }

  // Finding: SqlPred refuses any LIKE with an ESCAPE clause or binary flag
  // (unsupported), while DuckDB accepts it. Recorded, not fixed here.
  "LIKE ... ESCAPE" should "escape percent, underscore, and the escape itself" ignore {
    agree("select k from words where w like '!%' escape '!' order by k")
    agree("select k from words where w like 'A!_ple' escape '!' order by k")
  }

  "AND, OR, and NOT" should "use three-valued logic in WHERE" in {
    agree("select k from nums where a > 1 and b > 1 order by k")
    agree("select k from nums where a > 1 or b > 1 order by k")
    agree("select k from nums where not (a > 1) order by k")
    agree("select k from nums where a > 1 and b is null order by k")
    agree("select k from nums where a is null or b is null order by k")
  }

  it should "use three-valued logic in CASE WHEN" in {
    agree(
      "select k, case when a > 1 then 'big' when not (a > 1) then 'small' else 'unknown' end as band from nums order by k",
    )
    agree(
      "select k, case when a > 1 or b > 1 then 'either' else 'neither' end as either from nums order by k",
    )
  }

  it should "use three-valued logic in cross-product conditions" in {
    agree(
      "select n.k, p.k from nums n join pairs p on n.a = p.x where n.b = p.y order by n.k, p.k",
    )
    agree(
      "select n.k, p.k from nums n join pairs p on n.a = p.x where n.b = p.y or n.a is null order by n.k, p.k",
    )
  }

  "COALESCE" should "pick the first non-null argument" in {
    agree("select k, coalesce(a, b, 99) as filled from nums order by k")
    agree("select k, coalesce(a, b) as filled from nums order by k")
  }

  "NULLIF" should "null equal int arguments" in {
    agree("select k, nullif(a, 2) as n from nums order by k")
  }

  // Finding: nullif on a string column against a string literal is refused at bind time
  // ("a string is not supported"), while DuckDB accepts it. Recorded, not fixed here.
  it should "null equal string arguments" ignore {
    agree("select k, nullif(w, 'banana') as n from words order by k")
  }

  // Finding: nullif on a Decimal column against a decimal literal is refused at bind time,
  // while DuckDB accepts it. Recorded, not fixed here.
  it should "null equal decimal arguments" ignore {
    agree("select k, nullif(d, 2.50) as n from nums order by k")
  }

  "string predicates" should "compare with trailing spaces, empty strings, and non-ASCII text" in {
    agree("select k from words where w = 'pad ' order by k")
    agree("select k from words where w = '' order by k")
    agree("select k from words where w > 'B' order by k")
    agree("select k from words where w between 'Apple' and 'banana' order by k")
  }

  it should "check prefix, suffix, and containment" in {
    agree("select k from words where starts_with(w, 'Ap') order by k")
    agree("select k from words where ends_with(w, 'na') order by k")
    agree("select k from words where contains(w, 'an') order by k")
  }
