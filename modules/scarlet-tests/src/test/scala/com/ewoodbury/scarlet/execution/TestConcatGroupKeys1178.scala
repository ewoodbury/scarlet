package com.ewoodbury.scarlet.execution

import java.time.LocalDate

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1178: string concatenation (`||` and `CONCAT`) in group keys, join keys and
 * `ORDER BY`, with NULLs, numbers, dates and empty strings, through [[SqlQueryCheck.agreePaths]]
 * against the DuckDB oracle. `CONCAT` as a grouping key works (it skips NULL arguments, so a NULL
 * `s` lands in the `!` group); `||` as a grouping or join key and `CONCAT` of a date are refused
 * by name. `||` in a select list ordered by alias, and `DISTINCT` over `||` ordered by ordinal,
 * agree with DuckDB. Plain `||`/`CONCAT` select-list behavior is covered by 1041; string functions
 * in group/join keys by 1124.
 */
final class TestConcatGroupKeys1178 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply)),
        input(
          "n",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(10),
            Cell.Int32(20),
            Cell.Null,
            Cell.Int32(20),
            Cell.Int32(-5),
            Cell.Int32(0),
            Cell.Int32(100),
            Cell.Int32(20),
          ),
        ),
        input(
          "s",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("ab"),
            Cell.Utf8("AB"),
            Cell.Utf8("abc"),
            Cell.Utf8("ab"),
            Cell.Utf8(""),
            Cell.Utf8("c"),
            Cell.Utf8("abc"),
            Cell.Null,
          ),
        ),
        input(
          "d",
          ColumnKind.Date,
          Vector(
            Cell.Date(day("2024-02-29")),
            Cell.Date(day("2024-03-01")),
            Cell.Date(day("2023-12-31")),
            Cell.Date(day("2024-01-01")),
            Cell.Null,
            Cell.Date(day("2023-02-28")),
            Cell.Date(day("2024-12-31")),
            Cell.Date(day("2025-01-01")),
          ),
        ),
      ),
      2,
    ),
    "other" -> DatasetPlans.ofColumns(
      Vector(
        input("ok", ColumnKind.Int32, Vector(Cell.Int32(20), Cell.Int32(30), Cell.Int32(99))),
        input("os", ColumnKind.Utf8, Vector(Cell.Utf8("ab!"), Cell.Utf8("zz"), Cell.Utf8("ab!"))),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty[Cell]),
        input("s", ColumnKind.Utf8, Vector.empty[Cell]),
      ),
      1,
    ),
  )

  private def agree(sql: String, rows: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, rows, tables)

  "CONCAT as a group key" should "match DuckDB, skipping NULLs" in {
    agree(
      "select concat(s, '!') as v, count(*) as c from t group by concat(s, '!') order by v",
      List(
        Vector(Cell.Utf8("!"), Cell.Int64(2L)),
        Vector(Cell.Utf8("AB!"), Cell.Int64(1L)),
        Vector(Cell.Utf8("ab!"), Cell.Int64(2L)),
        Vector(Cell.Utf8("abc!"), Cell.Int64(2L)),
        Vector(Cell.Utf8("c!"), Cell.Int64(1L)),
      ),
    )
    agree(
      "select concat(s, n) as v, count(*) as c from t group by concat(s, n) order by v",
      List(
        Vector(Cell.Utf8("-5"), Cell.Int64(1L)),
        Vector(Cell.Utf8("20"), Cell.Int64(1L)),
        Vector(Cell.Utf8("AB20"), Cell.Int64(1L)),
        Vector(Cell.Utf8("ab10"), Cell.Int64(1L)),
        Vector(Cell.Utf8("ab20"), Cell.Int64(1L)),
        Vector(Cell.Utf8("abc"), Cell.Int64(1L)),
        Vector(Cell.Utf8("abc100"), Cell.Int64(1L)),
        Vector(Cell.Utf8("c0"), Cell.Int64(1L)),
      ),
    )
    agree(
      "select concat(s, '-', s) as v, count(*) as c from t group by concat(s, '-', s) order by v",
      List(
        Vector(Cell.Utf8("-"), Cell.Int64(2L)),
        Vector(Cell.Utf8("AB-AB"), Cell.Int64(1L)),
        Vector(Cell.Utf8("ab-ab"), Cell.Int64(2L)),
        Vector(Cell.Utf8("abc-abc"), Cell.Int64(2L)),
        Vector(Cell.Utf8("c-c"), Cell.Int64(1L)),
      ),
    )
    agree(
      "select concat(s, '!') as v, count(*) as c from empty group by concat(s, '!') order by v",
      List.empty,
    )
  }

  "CONCAT in a select list" should "match DuckDB, skipping NULLs" in {
    agree(
      "select k, concat(s, '!') from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("ab!")),
        Vector(Cell.Int32(2), Cell.Utf8("AB!")),
        Vector(Cell.Int32(3), Cell.Utf8("abc!")),
        Vector(Cell.Int32(4), Cell.Utf8("ab!")),
        Vector(Cell.Int32(5), Cell.Utf8("!")),
        Vector(Cell.Int32(6), Cell.Utf8("c!")),
        Vector(Cell.Int32(7), Cell.Utf8("abc!")),
        Vector(Cell.Int32(8), Cell.Utf8("!")),
      ),
    )
    agree(
      "select k, concat(concat(s, '-'), 'x') from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("ab-x")),
        Vector(Cell.Int32(2), Cell.Utf8("AB-x")),
        Vector(Cell.Int32(3), Cell.Utf8("abc-x")),
        Vector(Cell.Int32(4), Cell.Utf8("ab-x")),
        Vector(Cell.Int32(5), Cell.Utf8("-x")),
        Vector(Cell.Int32(6), Cell.Utf8("c-x")),
        Vector(Cell.Int32(7), Cell.Utf8("abc-x")),
        Vector(Cell.Int32(8), Cell.Utf8("-x")),
      ),
    )
  }

  "concatenation in ORDER BY" should "match DuckDB through an alias" in {
    agree(
      "select k, s || '!' as v from t order by v, k",
      List(
        Vector(Cell.Int32(5), Cell.Utf8("!")),
        Vector(Cell.Int32(2), Cell.Utf8("AB!")),
        Vector(Cell.Int32(1), Cell.Utf8("ab!")),
        Vector(Cell.Int32(4), Cell.Utf8("ab!")),
        Vector(Cell.Int32(3), Cell.Utf8("abc!")),
        Vector(Cell.Int32(7), Cell.Utf8("abc!")),
        Vector(Cell.Int32(6), Cell.Utf8("c!")),
        Vector(Cell.Int32(8), Cell.Null),
      ),
    )
    agree(
      "select distinct s || '!' from t order by 1",
      List(
        Vector(Cell.Utf8("!")),
        Vector(Cell.Utf8("AB!")),
        Vector(Cell.Utf8("ab!")),
        Vector(Cell.Utf8("abc!")),
        Vector(Cell.Utf8("c!")),
        Vector(Cell.Null),
      ),
    )
  }

  "concatenation as a group or join key" should "be refused by name" in {
    // DuckDB groups and joins on these; Scarlet only takes CONCAT as a group key.
    refusedAtCollect(
      "select s || '!' as v, count(*) as c from t group by s || '!' order by v",
      "that SQL syntax is not supported",
      tables,
    )
    refusedAtCollect(
      "select s || n as v, count(*) as c from t group by s || n order by v",
      "that SQL syntax is not supported",
      tables,
    )
    refusedAtCollect(
      "select s || '-' || s as v, count(*) as c from t group by s || '-' || s order by v",
      "that SQL syntax is not supported",
      tables,
    )
    refusedAtCollect(
      "select s || '!' as v, sum(n) as tot from t group by s || '!' order by v",
      "that SQL syntax is not supported",
      tables,
    )
    refusedAtCollect(
      "select concat(s, d) as v, count(*) as c from t group by concat(s, d) order by v",
      "concat of Date is not supported",
      tables,
    )
    refusedAtCollect(
      "select t.k from t join other on s || '!' = other.os order by t.k",
      "that SQL syntax is not supported",
      tables,
    )
    refusedAtCollect(
      "select t.k from t join other on concat(s, '!') = other.os order by t.k",
      "that SQL syntax is not supported",
      tables,
    )
  }
