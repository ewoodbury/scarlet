package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 1692: single-key `IN` / `NOT IN` over a plain subquery distincts its key with a
 * Present-only group, not a sum/min/max bundle. The three-valued rules are pinned against DuckDB
 * with [[SqlQueryCheck.agreePaths]]: a NULL in the inner side poisons every `NOT IN` non-match,
 * a NULL outer key matches nothing, an empty inner side keeps every non-null outer key for
 * `NOT IN` and none for `IN`. The grouped (`HAVING`) path still groups with its measure.
 */
final class TestMembershipPresent1692 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def ids(values: Int*): List[Vector[Cell]] = values.map(v => Vector(Cell.Int32(v))).toList

  private val outer: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply)),
      input(
        "k",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(1),
          Cell.Int32(2),
          Cell.Null,
          Cell.Int32(3),
          Cell.Int32(2),
          Cell.Int32(4),
          Cell.Null,
          Cell.Int32(5),
        ),
      ),
    ),
    2,
  )

  private val keys: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input(
        "k",
        ColumnKind.Int32,
        Vector(Cell.Int32(2), Cell.Int32(3), Cell.Int32(2), Cell.Int32(4), Cell.Int32(6)),
      ),
      input("v", ColumnKind.Int64, Vector(Cell.Int64(20), Cell.Int64(5), Cell.Int64(25), Cell.Int64(10), Cell.Int64(40))),
    ),
    2,
  )

  private val keysNull: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(input("k", ColumnKind.Int32, Vector(Cell.Int32(2), Cell.Null, Cell.Int32(4)))),
    1,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(WideInput.ints("k", Array.empty[Int])),
    1,
  )

  private val words: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5).map(Cell.Int32.apply)),
      input(
        "w",
        ColumnKind.Utf8,
        Vector(
          Cell.Utf8("apple"),
          Cell.Utf8("banana"),
          Cell.Null,
          Cell.Utf8("cherry"),
          Cell.Utf8("apple"),
        ),
      ),
    ),
    2,
  )

  private val wordKeys: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(input("w", ColumnKind.Utf8, Vector(Cell.Utf8("apple"), Cell.Utf8("banana")))),
    1,
  )

  private val days: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("id", ColumnKind.Int32, Vector(1, 2, 3, 4).map(Cell.Int32.apply)),
      input("d", ColumnKind.Date, Vector(Cell.Date(0), Cell.Date(1), Cell.Null, Cell.Date(3))),
    ),
    1,
  )

  private val dayKeys: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(input("d", ColumnKind.Date, Vector(Cell.Date(1), Cell.Date(3)))),
    1,
  )

  private val tables: Map[String, Dataset[Row]] =
    Map("o" -> outer, "k" -> keys, "kn" -> keysNull, "e" -> empty, "w" -> words, "wk" -> wordKeys, "d" -> days, "dk" -> dayKeys)

  "IN over a plain subquery" should "keep matching keys only" in {
    agreePaths("select id from o where k in (select k from k) order by id", ids(2, 4, 5, 6), tables)
  }

  "NOT IN over a plain subquery" should "keep non-matching non-null keys" in {
    agreePaths("select id from o where k not in (select k from k) order by id", ids(1, 8), tables)
  }

  "NOT IN over a subquery with a null key" should "give no rows" in {
    agreePaths("select id from o where k not in (select k from kn) order by id", List.empty[Vector[Cell]], tables)
  }

  "IN over an empty subquery" should "give no rows" in {
    agreePaths("select id from o where k in (select k from e) order by id", List.empty[Vector[Cell]], tables)
  }

  "NOT IN over an empty subquery" should "keep every key, nulls included" in {
    // An empty inner side makes `x NOT IN ()` true for every x, null included.
    agreePaths("select id from o where k not in (select k from e) order by id", ids(1, 2, 3, 4, 5, 6, 7, 8), tables)
  }

  "IN over a filtered subquery" should "see only rows above the filter" in {
    agreePaths("select id from o where k in (select k from k where v > 15) order by id", ids(2, 5), tables)
  }

  "NOT IN over a filtered subquery" should "keep keys the filter removes" in {
    // Inner set is {2, 6} (v > 15, k not null); k = 1, 3, 4, 5 do not match.
    agreePaths("select id from o where k not in (select k from k where v > 15 and k is not null) order by id", ids(1, 4, 6, 8), tables)
  }

  "IN over string keys" should "keep matching words only" in {
    agreePaths("select id from w where w in (select w from wk) order by id", ids(1, 2, 5), tables)
  }

  "NOT IN over string keys" should "keep non-matching non-null words" in {
    agreePaths("select id from w where w not in (select w from wk) order by id", ids(4), tables)
  }

  "IN over date keys" should "keep matching dates only" in {
    agreePaths("select id from d where d in (select d from dk) order by id", ids(2, 4), tables)
  }

  "NOT IN over date keys" should "keep non-matching non-null dates" in {
    agreePaths("select id from d where d not in (select d from dk) order by id", ids(1), tables)
  }

  "IN over a grouped subquery with HAVING" should "keep keys whose count passes" in {
    // Only k = 2 appears twice, and both outer rows with k = 2 match.
    agreePaths(
      "select id from o where k in (select k from k group by k having count(*) >= 2) order by id",
      ids(2, 5),
      tables,
    )
  }
