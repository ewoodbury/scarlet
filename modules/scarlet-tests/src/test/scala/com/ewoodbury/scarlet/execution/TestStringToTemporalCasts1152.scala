package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1152: casting strings to DATE and TIMESTAMP — valid ISO forms, missing parts, extra
 * spaces, invalid days (Feb 30), out-of-range years and NULLs. `DATE` results are compared with
 * [[SqlQueryCheck.samePaths]] because the DuckDB oracle reads DATE back as an Int32 day count;
 * `TIMESTAMP` results run through [[SqlQueryCheck.agreePaths]]. Invalid `CAST`s must raise a named
 * error and `TRY_CAST` must null them.
 *
 * Fixture `t(id, s)`: 1 '2024-02-29', 2 '2023-02-29', 3 '2024-01-15 10:30:00', 4 '2024-01-15', 5 '
 * 2024-01-15 ', 6 '2024-02-30', 7 '0001-01-01', 8 '9999-12-31', 9 NULL, 10 '2024-13-01', 11
 * '2024-01-15T10:30:00', 12 '2024-01-15 10:30:00.123456'.
 */
final class TestStringToTemporalCasts1152 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)),
        WideInput.nullableStrings(
          "s",
          Array(
            "2024-02-29",
            "2023-02-29",
            "2024-01-15 10:30:00",
            "2024-01-15",
            " 2024-01-15 ",
            "2024-02-30",
            "0001-01-01",
            "9999-12-31",
            "x",
            "2024-13-01",
            "2024-01-15T10:30:00",
            "2024-01-15 10:30:00.123456",
          ),
          Array(true, true, true, true, true, true, true, true, false, true, true, true),
        ),
      ),
      1,
    ),
  )

  private def dates(sql: String, rows: List[Vector[Cell]]): Unit =
    val (columnar, _) = samePaths(sql, input)
    columnar shouldBe rows

  "cast of a string column to date" should "parse valid ISO dates and a null" in {
    dates(
      "select id, cast(s as date) from t where id in (1, 7, 8, 9) order by id",
      List(
        Vector(Cell.Int32(1), Cell.Date(19782)),
        Vector(Cell.Int32(7), Cell.Date(-719162)),
        Vector(Cell.Int32(8), Cell.Date(2932896)),
        Vector(Cell.Int32(9), Cell.Null),
      ),
    )
  }

  "cast of a string column to timestamp" should "parse date-times, date-only and T forms" in {
    agreePaths(
      "select id, cast(s as timestamp) from t where id in (3, 4, 11, 12) order by id",
      List(
        Vector(Cell.Int32(3), Cell.Timestamp(1705314600000000L)),
        Vector(Cell.Int32(4), Cell.Timestamp(1705276800000000L)),
        Vector(Cell.Int32(11), Cell.Timestamp(1705314600000000L)),
        Vector(Cell.Int32(12), Cell.Timestamp(1705314600123456L)),
      ),
      input,
    )
  }

  "cast of a string column to timestamp" should "keep a null" in {
    agreePaths(
      "select id, cast(s as timestamp) from t where id = 9",
      List(Vector(Cell.Int32(9), Cell.Null)),
      input,
    )
  }

  "try_cast of a string column to date" should "null invalid dates and keep valid ones" in {
    // Ids 3 (date-time) and 5 (spaces) are pending below: DuckDB takes the date part and
    // trims, Scarlet returns Null for both in the column path.
    dates(
      "select id, try_cast(s as date) from t where id in (1, 2, 4, 6, 7, 8, 9, 10) order by id",
      List(
        Vector(Cell.Int32(1), Cell.Date(19782)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(4), Cell.Date(19737)),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), Cell.Date(-719162)),
        Vector(Cell.Int32(8), Cell.Date(2932896)),
        Vector(Cell.Int32(9), Cell.Null),
        Vector(Cell.Int32(10), Cell.Null),
      ),
    )
  }

  "try_cast of a date-time or spaced date string to date" should "match DuckDB" in {
    dates(
      "select id, try_cast(s as date) from t where id in (3, 5, 11, 12) order by id",
      List(
        Vector(Cell.Int32(3), Cell.Date(19737)),
        Vector(Cell.Int32(5), Cell.Date(19737)),
        Vector(Cell.Int32(11), Cell.Date(19737)),
        Vector(Cell.Int32(12), Cell.Date(19737)),
      ),
    )
  }

  "try_cast of a string column to timestamp" should "null invalid date-times" in {
    agreePaths(
      "select id, try_cast(s as timestamp) from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Timestamp(1709164800000000L)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Timestamp(1705314600000000L)),
        Vector(Cell.Int32(4), Cell.Timestamp(1705276800000000L)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), Cell.Timestamp(-62135596800000000L)),
        Vector(Cell.Int32(8), Cell.Timestamp(253402214400000000L)),
        Vector(Cell.Int32(9), Cell.Null),
        Vector(Cell.Int32(10), Cell.Null),
        Vector(Cell.Int32(11), Cell.Timestamp(1705314600000000L)),
        Vector(Cell.Int32(12), Cell.Timestamp(1705314600123456L)),
      ),
      input,
    )
  }

  "cast of a non-leap Feb 29 to date" should "raise a named error" in {
    refusedAtCollect("select cast(s as date) from t where id = 2", "2023-02-29", input)
  }

  "cast of Feb 30 to date" should "raise a named error" in {
    refusedAtCollect("select cast(s as date) from t where id = 6", "2024-02-30", input)
  }

  "cast of a month 13 to date" should "raise a named error" in {
    refusedAtCollect("select cast(s as date) from t where id = 10", "2024-13-01", input)
  }

  "cast of Feb 30 to timestamp" should "raise a named error" in {
    refusedAtCollect("select cast(s as timestamp) from t where id = 6", "2024-02-30", input)
  }

  "cast of a date-time string to date" should "take the date part, like DuckDB" in {
    dates(
      "select id, cast(s as date) from t where id in (3, 11, 12) order by id",
      List(
        Vector(Cell.Int32(3), Cell.Date(19737)),
        Vector(Cell.Int32(11), Cell.Date(19737)),
        Vector(Cell.Int32(12), Cell.Date(19737)),
      ),
    )
  }

  "cast of an invalid date-time string to date" should "raise a named error" in {
    refusedAtCollect(
      "select cast('2024-02-30 10:30:00' as date) from t where id = 1",
      "2024-02-30 10:30:00",
      input,
    )
    refusedAtCollect(
      "select cast('2024-01-15 25:00:00' as date) from t where id = 1",
      "2024-01-15 25:00:00",
      input,
    )
    refusedAtCollect(
      "select cast('2024-01-15junk' as date) from t where id = 1",
      "2024-01-15junk",
      input,
    )
    refusedAtCollect("select cast('   ' as date) from t where id = 1", "is not a date", input)
  }

  "try_cast of an invalid date-time string to date" should "null it" in {
    dates(
      "select try_cast('2024-02-30 10:30:00' as date), try_cast('2024-01-15 25:00:00' as date), " +
        "try_cast('2024-01-15junk' as date), try_cast('   ' as date) from t where id = 1",
      List(Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Null)),
    )
  }

  "a cast to date in WHERE" should "stay refused: DuckDB returns id 1 for id = 1" in {
    refusedAtCollect(
      "select id from t where id = 1 and cast(s as date) = date '2024-02-29'",
      "does not apply",
      input,
    )
  }

  "try_cast of a bad literal to date" should "null it" in {
    dates(
      "select try_cast('2023-02-29' as date), try_cast('2024-02-29' as date) from t where id = 1",
      List(Vector(Cell.Null, Cell.Date(19782))),
    )
  }

  "cast of a bad literal to timestamp" should "raise a named error" in {
    refusedAtCollect(
      "select cast('not-a-date' as timestamp) from t where id = 1",
      "not-a-date",
      input,
    )
  }

  "try_cast of a string with spaces to date" should "trim and parse" in {
    dates(
      "select try_cast(' 2024-01-15 ' as date) from t where id = 1",
      List(Vector(Cell.Date(19737))),
    )
  }

  "cast of a date literal to timestamp" should "give midnight" in {
    agreePaths(
      "select cast(date '2024-01-15' as timestamp) from t where id = 1",
      List(Vector(Cell.Timestamp(1705276800000000L))),
      input,
    )
    agreePaths(
      "select cast(cast('2024-01-15' as date) as timestamp) from t where id = 1",
      List(Vector(Cell.Timestamp(1705276800000000L))),
      input,
    )
    agreePaths(
      "select cast(date '1969-12-31' as timestamp) from t where id = 1",
      List(Vector(Cell.Timestamp(-86400000000L))),
      input,
    )
    agreePaths(
      "select cast(cast(null as date) as timestamp) from t where id = 1",
      List(Vector(Cell.Null)),
      input,
    )
  }
