package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1082: ordering and `MIN`/`MAX` on strings that differ only in case, are prefixes of
 * each other, are empty, or hold non-ASCII multi-byte characters, in `GROUP BY`, window `ORDER BY`
 * and `DISTINCT`, with `NULL`s, duplicates and an empty input. Ordering is byte order (uppercase
 * before lowercase, a prefix before its extensions, `Ä` before `é`), so `MIN` is the empty string
 * and `MAX` is `éclair`. Case-folding groupings were pinned in 962; this suite takes the raw
 * strings. Every query runs through [[SqlQueryCheck.agreePaths]]: optimize on and off, the row
 * path, and the DuckDB oracle, with pinned expected rows.
 */
final class TestStringOrdering1082 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val w: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints(
        "id",
        Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14),
      ),
      WideInput.nullableStrings(
        "s",
        Array(
          "banana",
          "Banana",
          "BANANA",
          "ban",
          "banana",
          "",
          "a",
          "aa",
          "éclair",
          "zebra",
          "Äpfel",
          "apple",
          "Apple",
          "dropped",
        ),
        Array(
          true, true, true, true, true, true, true, true, true, true, true, true, true, false,
        ),
      ),
    ),
    2,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty),
      WideInput.nullableStrings("s", Array.empty, Array.empty),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] = Map("w" -> w, "e" -> empty)

  private def row(id: Int, s: Cell): Vector[Cell] = Vector(Cell.Int32(id), s)

  "ascending order" should "sort by bytes, prefixes first, nulls last" in {
    agreePaths(
      "select id, s from w order by s asc nulls last, id",
      List(
        row(6, Cell.Utf8("")),
        row(13, Cell.Utf8("Apple")),
        row(3, Cell.Utf8("BANANA")),
        row(2, Cell.Utf8("Banana")),
        row(7, Cell.Utf8("a")),
        row(8, Cell.Utf8("aa")),
        row(12, Cell.Utf8("apple")),
        row(4, Cell.Utf8("ban")),
        row(1, Cell.Utf8("banana")),
        row(5, Cell.Utf8("banana")),
        row(10, Cell.Utf8("zebra")),
        row(11, Cell.Utf8("Äpfel")),
        row(9, Cell.Utf8("éclair")),
        row(14, Cell.Null),
      ),
      tables,
    )
  }

  "descending order" should "reverse the byte order, nulls last" in {
    agreePaths(
      "select id, s from w order by s desc nulls last, id",
      List(
        row(9, Cell.Utf8("éclair")),
        row(11, Cell.Utf8("Äpfel")),
        row(10, Cell.Utf8("zebra")),
        row(1, Cell.Utf8("banana")),
        row(5, Cell.Utf8("banana")),
        row(4, Cell.Utf8("ban")),
        row(12, Cell.Utf8("apple")),
        row(8, Cell.Utf8("aa")),
        row(7, Cell.Utf8("a")),
        row(2, Cell.Utf8("Banana")),
        row(3, Cell.Utf8("BANANA")),
        row(13, Cell.Utf8("Apple")),
        row(6, Cell.Utf8("")),
        row(14, Cell.Null),
      ),
      tables,
    )
  }

  "min and max" should "reach the empty string and the highest byte order" in {
    agreePaths(
      "select min(s), max(s) from w",
      List(Vector(Cell.Utf8(""), Cell.Utf8("éclair"))),
      tables,
    )
  }

  "min and max over the first five rows" should "use byte order, not case folding" in {
    agreePaths(
      "select min(s), max(s) from w where id <= 5",
      List(Vector(Cell.Utf8("BANANA"), Cell.Utf8("banana"))),
      tables,
    )
  }

  "distinct strings" should "list each value once, null last" in {
    agreePaths(
      "select distinct s from w order by s asc nulls last",
      List(
        Vector(Cell.Utf8("")),
        Vector(Cell.Utf8("Apple")),
        Vector(Cell.Utf8("BANANA")),
        Vector(Cell.Utf8("Banana")),
        Vector(Cell.Utf8("a")),
        Vector(Cell.Utf8("aa")),
        Vector(Cell.Utf8("apple")),
        Vector(Cell.Utf8("ban")),
        Vector(Cell.Utf8("banana")),
        Vector(Cell.Utf8("zebra")),
        Vector(Cell.Utf8("Äpfel")),
        Vector(Cell.Utf8("éclair")),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "grouping by the raw string" should "count the duplicate, nulls last" in {
    agreePaths(
      "select s, count(*) from w group by s order by s asc nulls last",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8("Apple"), Cell.Int64(1L)),
        Vector(Cell.Utf8("BANANA"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Banana"), Cell.Int64(1L)),
        Vector(Cell.Utf8("a"), Cell.Int64(1L)),
        Vector(Cell.Utf8("aa"), Cell.Int64(1L)),
        Vector(Cell.Utf8("apple"), Cell.Int64(1L)),
        Vector(Cell.Utf8("ban"), Cell.Int64(1L)),
        Vector(Cell.Utf8("banana"), Cell.Int64(2L)),
        Vector(Cell.Utf8("zebra"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Äpfel"), Cell.Int64(1L)),
        Vector(Cell.Utf8("éclair"), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "grouping by count then string" should "put the duplicate first, nulls last" in {
    agreePaths(
      "select s, count(*) from w group by s order by count(*) desc, s asc nulls last",
      List(
        Vector(Cell.Utf8("banana"), Cell.Int64(2L)),
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8("Apple"), Cell.Int64(1L)),
        Vector(Cell.Utf8("BANANA"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Banana"), Cell.Int64(1L)),
        Vector(Cell.Utf8("a"), Cell.Int64(1L)),
        Vector(Cell.Utf8("aa"), Cell.Int64(1L)),
        Vector(Cell.Utf8("apple"), Cell.Int64(1L)),
        Vector(Cell.Utf8("ban"), Cell.Int64(1L)),
        Vector(Cell.Utf8("zebra"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Äpfel"), Cell.Int64(1L)),
        Vector(Cell.Utf8("éclair"), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "strings above 'banana'" should "find only the higher byte orders" in {
    agreePaths(
      "select id from w where s > 'banana' order by id",
      List(Vector(Cell.Int32(9)), Vector(Cell.Int32(10)), Vector(Cell.Int32(11))),
      tables,
    )
  }

  "strings below 'a'" should "find the empty and uppercase strings" in {
    agreePaths(
      "select id from w where s < 'a' order by id",
      List(
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(6)),
        Vector(Cell.Int32(13)),
      ),
      tables,
    )
  }

  "strings between 'a' and 'banana'" should "include both ends and the prefixes" in {
    agreePaths(
      "select id from w where s between 'a' and 'banana' order by id",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(5)),
        Vector(Cell.Int32(7)),
        Vector(Cell.Int32(8)),
        Vector(Cell.Int32(12)),
      ),
      tables,
    )
  }

  "strings at or above 'éclair'" should "find only the highest byte order" in {
    agreePaths(
      "select id from w where s >= 'éclair' order by id",
      List(Vector(Cell.Int32(9))),
      tables,
    )
  }

  "an exact string" should "match both duplicates" in {
    agreePaths(
      "select id from w where s = 'banana' order by id",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(5))),
      tables,
    )
  }

  "the null test" should "find only the null row" in {
    agreePaths(
      "select id from w where s is null order by id",
      List(Vector(Cell.Int32(14))),
      tables,
    )
  }

  "rank over the string order" should "share a rank for the duplicate" in {
    agreePaths(
      "select id, rank() over (order by s asc nulls last) from w order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(9L)),
        Vector(Cell.Int32(2), Cell.Int64(4L)),
        Vector(Cell.Int32(3), Cell.Int64(3L)),
        Vector(Cell.Int32(4), Cell.Int64(8L)),
        Vector(Cell.Int32(5), Cell.Int64(9L)),
        Vector(Cell.Int32(6), Cell.Int64(1L)),
        Vector(Cell.Int32(7), Cell.Int64(5L)),
        Vector(Cell.Int32(8), Cell.Int64(6L)),
        Vector(Cell.Int32(9), Cell.Int64(13L)),
        Vector(Cell.Int32(10), Cell.Int64(11L)),
        Vector(Cell.Int32(11), Cell.Int64(12L)),
        Vector(Cell.Int32(12), Cell.Int64(7L)),
        Vector(Cell.Int32(13), Cell.Int64(2L)),
        Vector(Cell.Int32(14), Cell.Int64(14L)),
      ),
      tables,
    )
  }

  "row_number over the descending order" should "number the byte order" in {
    agreePaths(
      "select id, row_number() over (order by s desc nulls last, id) from w order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(4L)),
        Vector(Cell.Int32(2), Cell.Int64(10L)),
        Vector(Cell.Int32(3), Cell.Int64(11L)),
        Vector(Cell.Int32(4), Cell.Int64(6L)),
        Vector(Cell.Int32(5), Cell.Int64(5L)),
        Vector(Cell.Int32(6), Cell.Int64(13L)),
        Vector(Cell.Int32(7), Cell.Int64(9L)),
        Vector(Cell.Int32(8), Cell.Int64(8L)),
        Vector(Cell.Int32(9), Cell.Int64(1L)),
        Vector(Cell.Int32(10), Cell.Int64(3L)),
        Vector(Cell.Int32(11), Cell.Int64(2L)),
        Vector(Cell.Int32(12), Cell.Int64(7L)),
        Vector(Cell.Int32(13), Cell.Int64(12L)),
        Vector(Cell.Int32(14), Cell.Int64(14L)),
      ),
      tables,
    )
  }

  "min and max over empty input" should "give nulls" in {
    agreePaths(
      "select min(s), max(s) from e",
      List(Vector(Cell.Null, Cell.Null)),
      tables,
    )
  }

  "distinct over empty input" should "give no rows" in {
    agreePaths(
      "select distinct s from e order by s asc nulls last",
      List.empty[Vector[Cell]],
      tables,
    )
  }
