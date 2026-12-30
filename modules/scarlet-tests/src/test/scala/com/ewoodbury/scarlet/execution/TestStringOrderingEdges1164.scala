package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1164: string comparison and ordering edge cases — empty strings, trailing spaces,
 * non-ASCII, case differences and NULLs, in `ORDER BY`, `MIN`/`MAX`, `GROUP BY` and join keys.
 * Ordering is byte order (uppercase before lowercase, prefixes first, `é`/`Ä` after ASCII). Every
 * query runs through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the
 * DuckDB oracle).
 *
 * Fixture `t(id, s)`: (1,'apple'),(2,'Apple'),(3,''),(4,' '),(5,'apple '),(6,'banana'),
 * (7,'Banana'),(8,'éclair'),(9,'eclair'),(10,NULL),(11,'apple'),(12,'zebra'),
 * (13,'Äpfel'),(14,'a'); `u(id, s)`: (1,'apple'),(2,'Apple'),(3,'éclair'),(4,'missing').
 */
final class TestStringOrderingEdges1164 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14)),
        WideInput.nullableStrings(
          "s",
          Array(
            "apple",
            "Apple",
            "",
            " ",
            "apple ",
            "banana",
            "Banana",
            "éclair",
            "eclair",
            "x",
            "apple",
            "zebra",
            "Äpfel",
            "a",
          ),
          Array(true, true, true, true, true, true, true, true, true, false, true, true, true,
            true),
        ),
      ),
      1,
    ),
    "u" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4)),
        WideInput.strings("s", Array("apple", "Apple", "éclair", "missing")),
      ),
      1,
    ),
  )

  private def agree(sql: String, rows: List[Vector[Cell]]): Unit = agreePaths(sql, rows, input)

  private def ids(sql: String, values: List[Int]): Unit =
    agree(sql, values.map(id => Vector(Cell.Int32(id))))

  private def ordered(idsAndStrings: List[(Int, Option[String])]): List[Vector[Cell]] =
    idsAndStrings.map((id, s) => Vector(Cell.Int32(id), s.fold(Cell.Null: Cell)(Cell.Utf8(_))))

  "order by s ascending with nulls last" should "use byte order" in {
    agree(
      "select id, s from t order by s nulls last, id",
      ordered(
        List(
          (3, Some("")),
          (4, Some(" ")),
          (2, Some("Apple")),
          (7, Some("Banana")),
          (14, Some("a")),
          (1, Some("apple")),
          (11, Some("apple")),
          (5, Some("apple ")),
          (6, Some("banana")),
          (9, Some("eclair")),
          (12, Some("zebra")),
          (13, Some("Äpfel")),
          (8, Some("éclair")),
          (10, None),
        ),
      ),
    )
  }

  "order by s descending with nulls last" should "reverse byte order" in {
    agree(
      "select id, s from t order by s desc nulls last, id",
      ordered(
        List(
          (8, Some("éclair")),
          (13, Some("Äpfel")),
          (12, Some("zebra")),
          (9, Some("eclair")),
          (6, Some("banana")),
          (5, Some("apple ")),
          (1, Some("apple")),
          (11, Some("apple")),
          (14, Some("a")),
          (7, Some("Banana")),
          (2, Some("Apple")),
          (4, Some(" ")),
          (3, Some("")),
          (10, None),
        ),
      ),
    )
  }

  "s less than 'banana'" should "keep the byte-smaller strings" in {
    ids("select id from t where s < 'banana' order by id", List(1, 2, 3, 4, 5, 7, 11, 14))
  }

  "s less than or equal to 'apple'" should "keep the byte-smaller strings" in {
    ids("select id from t where s <= 'apple' order by id", List(1, 2, 3, 4, 7, 11, 14))
  }

  "s greater than 'apple'" should "keep the byte-larger strings" in {
    ids("select id from t where s > 'apple' order by id", List(5, 6, 8, 9, 12, 13))
  }

  "s greater than or equal to 'apple'" should "keep the byte-larger strings" in {
    ids("select id from t where s >= 'apple' order by id", List(1, 5, 6, 8, 9, 11, 12, 13))
  }

  "min and max by length group" should "take the byte extremes" in {
    agree(
      "select length(s), min(s), max(s) from t where s is not null group by length(s) order by length(s)",
      List(
        Vector(Cell.Int32(0), Cell.Utf8(""), Cell.Utf8("")),
        Vector(Cell.Int32(1), Cell.Utf8(" "), Cell.Utf8("a")),
        Vector(Cell.Int32(5), Cell.Utf8("Apple"), Cell.Utf8("Äpfel")),
        Vector(Cell.Int32(6), Cell.Utf8("Banana"), Cell.Utf8("éclair")),
      ),
    )
  }

  "group by s" should "count the distinct strings" in {
    agree(
      "select s, count(*) from t group by s order by s nulls last",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8(" "), Cell.Int64(1L)),
        Vector(Cell.Utf8("Apple"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Banana"), Cell.Int64(1L)),
        Vector(Cell.Utf8("a"), Cell.Int64(1L)),
        Vector(Cell.Utf8("apple"), Cell.Int64(2L)),
        Vector(Cell.Utf8("apple "), Cell.Int64(1L)),
        Vector(Cell.Utf8("banana"), Cell.Int64(1L)),
        Vector(Cell.Utf8("eclair"), Cell.Int64(1L)),
        Vector(Cell.Utf8("zebra"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Äpfel"), Cell.Int64(1L)),
        Vector(Cell.Utf8("éclair"), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
    )
  }

  "an inner join on the string key" should "stay refused: DuckDB returns (1,1),(2,2),(8,3),(11,1)" in {
    refused(
      "select t.id, u.id from t join u on t.s = u.s order by t.id",
      "a join key must be an int",
      input,
    )
  }

  "a left join on the string key" should "stay refused: DuckDB keeps all 14 rows, matched or not" in {
    refused(
      "select t.id, u.id from t left join u on t.s = u.s order by t.id",
      "a join key must be an int",
      input,
    )
  }

  "s between 'apple' and 'banana'" should "keep the byte-range strings" in {
    ids("select id from t where s between 'apple' and 'banana' order by id", List(1, 5, 6, 11))
  }

  "s not between 'apple' and 'banana'" should "keep the outside strings" in {
    ids(
      "select id from t where s not between 'apple' and 'banana' order by id",
      List(2, 3, 4, 7, 8, 9, 12, 13, 14),
    )
  }

  "lower(s) equal to 'apple'" should "stay refused: DuckDB returns ids 1, 2, 11" in {
    refused(
      "select id from t where lower(s) = 'apple' order by id",
      "a string is not supported",
      input,
    )
  }

  "upper(s) less than 'B'" should "stay refused: DuckDB returns ids 1, 2, 3, 4, 5, 11" in {
    refused(
      "select id from t where upper(s) < 'B' order by id",
      "a string is not supported",
      input,
    )
  }

  "order by length then s" should "stay refused: DuckDB orders by character length, then s, then id" in {
    refused(
      "select id, s from t where s is not null order by length(s), s, id",
      "ORDER BY is not supported",
      input,
    )
  }

  "distinct s" should "drop the duplicate apple" in {
    agree(
      "select distinct s from t order by s nulls last",
      List(
        Vector(Cell.Utf8("")),
        Vector(Cell.Utf8(" ")),
        Vector(Cell.Utf8("Apple")),
        Vector(Cell.Utf8("Banana")),
        Vector(Cell.Utf8("a")),
        Vector(Cell.Utf8("apple")),
        Vector(Cell.Utf8("apple ")),
        Vector(Cell.Utf8("banana")),
        Vector(Cell.Utf8("eclair")),
        Vector(Cell.Utf8("zebra")),
        Vector(Cell.Utf8("Äpfel")),
        Vector(Cell.Utf8("éclair")),
        Vector(Cell.Null),
      ),
    )
  }

  "s equal to 'apple ' with a trailing space" should "match only the trailing-space row" in {
    ids("select id from t where s = 'apple ' order by id", List(5))
  }

  "s not equal to 'apple'" should "keep every other non-null string" in {
    ids(
      "select id from t where s <> 'apple' order by id",
      List(2, 3, 4, 5, 6, 7, 8, 9, 12, 13, 14),
    )
  }

  "s less than the empty string" should "match nothing" in {
    ids("select id from t where s < '' order by id", List.empty)
  }
