package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 879: `TRY_CAST` of a literal returns null when the value does not parse or does not
 * fit, instead of failing, for text to int, long, double, decimal, date, and timestamp and for
 * narrowing numeric literals. Queries run through [[SqlQueryCheck.agreePaths]] (optimize on and
 * off, the row path, and the DuckDB oracle), except the date case, which runs through
 * [[SqlQueryCheck.samePaths]] because the DuckDB oracle reads DATE as an Int32 day count; the
 * `agreePaths` expectations pin the result kind as well as the values. `CAST` keeps failing on the
 * same values.
 */
final class TestTryCast879 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "try_cast of text to int" should "parse, round half up, and null on bad or out-of-range text" in {
    val _ = agreePaths(
      "select try_cast('42' as int), try_cast('  -7 ' as int), try_cast('12.5' as int), " +
        "try_cast('abc' as int), try_cast('3000000000' as int) from nums where k = 1",
      List(Vector(Cell.Int32(42), Cell.Int32(-7), Cell.Int32(13), Cell.Null, Cell.Null)),
      nums,
    )
  }

  "try_cast of text to bigint" should "parse a long and null on bad text" in {
    val _ = agreePaths(
      "select try_cast('9000000000' as bigint), try_cast('oops' as bigint) from nums where k = 1",
      List(Vector(Cell.Int64(9000000000L), Cell.Null)),
      nums,
    )
  }

  "try_cast of text to double" should "parse an exponent and null on bad text" in {
    val _ = agreePaths(
      "select try_cast('1.5' as double), try_cast('1e3' as double), try_cast('abc' as double) " +
        "from nums where k = 1",
      List(Vector(Cell.Float64(1.5), Cell.Float64(1000.0), Cell.Null)),
      nums,
    )
  }

  "try_cast of text to decimal" should "round half up and null on bad or too-wide text" in {
    val _ = agreePaths(
      "select try_cast('1.005' as decimal(10, 2)), try_cast('oops' as decimal(10, 2)), " +
        "try_cast('123456789.12' as decimal(10, 2)) from nums where k = 1",
      List(Vector(Cell.Decimal(10, 2, 101L), Cell.Null, Cell.Null)),
      nums,
    )
  }

  "try_cast of text to date" should "parse and null on a bad date" in {
    // The DuckDB oracle reads DATE as an Int32 day count, so this runs on Scarlet paths only.
    val (columnar, _) = samePaths(
      "select try_cast('2023-02-28' as date), try_cast('2023-02-29' as date) from nums where k = 1",
      nums,
    )
    columnar shouldBe List(Vector(Cell.Date(19416), Cell.Null))
  }

  "try_cast of text to timestamp" should "parse and null on a bad timestamp" in {
    val _ = agreePaths(
      "select try_cast('2023-01-01 00:00:00' as timestamp), try_cast('not-a-date' as timestamp) " +
        "from nums where k = 1",
      List(Vector(Cell.Timestamp(1672531200000000L), Cell.Null)),
      nums,
    )
  }

  "try_cast of numeric literals" should "widen, narrow, and null when out of range" in {
    val _ = agreePaths(
      "select try_cast(3000000000 as int), try_cast(42 as int), try_cast(9000000000 as bigint), " +
        "try_cast(1.5 as double), try_cast(1.5 as decimal(10, 2)), " +
        "try_cast(2.5 as decimal(10, 0)), try_cast(1.5 as int), try_cast(-1.5 as int) " +
        "from nums where k = 1",
      List(
        Vector(
          Cell.Null,
          Cell.Int32(42),
          Cell.Int64(9000000000L),
          Cell.Float64(1.5),
          Cell.Decimal(10, 2, 150L),
          Cell.Decimal(10, 0, 3L),
          Cell.Int32(2),
          Cell.Int32(-2),
        ),
      ),
      nums,
    )
  }

  "try_cast of a column" should "widen like CAST and keep a null" in {
    val _ = agreePaths(
      "select k, q, try_cast(q as bigint) as wide from nums order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(10)),
        Vector(Cell.Int32(2), Cell.Null, Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(4), Cell.Int64(4)),
      ),
      nums,
    )
  }

  "try_cast of NULL" should "stay a typed null" in {
    val _ = agreePaths(
      "select try_cast(null as int), try_cast(null as date) from nums where k = 1",
      List(Vector(Cell.Null, Cell.Null)),
      nums,
    )
  }

  "CAST" should "still fail on the values TRY_CAST nulls" in {
    refusedAtCollect("select cast('abc' as int) from nums where k = 1", "abc", nums)
    refusedAtCollect("select cast('3000000000' as int) from nums where k = 1", "3000000000", nums)
  }

  "try_cast of a text column" should "null bad, out-of-range, and null rows per row" in {
    val texts = Map(
      "texts" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3, 4, 5)),
          WideInput.nullableStrings(
            "x",
            Array("42", "oops", "3000000000", "12.5", "unused"),
            Array(true, true, true, true, false),
          ),
        ),
        1,
      ),
    )
    val _ = agreePaths(
      "select try_cast(x as int), try_cast(x as bigint), try_cast(x as double), " +
        "try_cast(x as decimal(10, 2)) from texts order by id",
      List(
        Vector(Cell.Int32(42), Cell.Int64(42), Cell.Float64(42.0), Cell.Decimal(10, 2, 4200)),
        Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Null),
        Vector(Cell.Null, Cell.Int64(3000000000L), Cell.Float64(3.0e9), Cell.Null),
        Vector(Cell.Int32(13), Cell.Int64(13), Cell.Float64(12.5), Cell.Decimal(10, 2, 1250)),
        Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Null),
      ),
      texts,
    )
  }

  "try_cast of a double column" should "round half up to an int and keep a null" in {
    val doubles = Map(
      "doubles" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3, 4)),
          WideInput.nullableDoubles(
            "v",
            Array(1.255, 2.675, 0.1, 0.0),
            Array(true, true, true, false),
          ),
        ),
        1,
      ),
    )
    val _ = agreePaths(
      "select try_cast(v as int) from doubles order by id",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(0)),
        Vector(Cell.Null),
      ),
      doubles,
    )
    val _ = agreePaths(
      "select try_cast(v as decimal(4, 2)) from doubles where id = 1",
      List(Vector(Cell.Decimal(4, 2, 125))),
      doubles,
    )
  }

  "try_cast of exponent and edge-dot literals" should "match DuckDB" in {
    val _ = agreePaths(
      "select try_cast(1.5e-3 as decimal(10, 6)), try_cast(1E3 as int), " +
        "try_cast(.5 as int), try_cast(5. as double), try_cast(1.25e2 as decimal(10, 2)) " +
        "from nums where k = 1",
      List(
        Vector(
          Cell.Decimal(10, 6, 1500),
          Cell.Int32(1000),
          Cell.Int32(1),
          Cell.Float64(5.0),
          Cell.Decimal(10, 2, 12500),
        ),
      ),
      nums,
    )
    // The DuckDB oracle reads 100.00 as Decimal(1, 0, 1), so this one pins the Scarlet paths.
    val (columnar, _) = samePaths(
      "select try_cast(1e2 as decimal(10, 2)) from nums where k = 1",
      nums,
    )
    columnar shouldBe List(Vector(Cell.Decimal(10, 2, 10000)))
  }

  "try_cast of hex, underscored, and infinity text" should "match DuckDB" in {
    // The DuckDB oracle cannot compare an infinity cell, so this pins the Scarlet paths.
    val (columnar, _) = samePaths(
      "select try_cast('0x10' as int), try_cast('4_2' as int), try_cast('inf' as double) " +
        "from nums where k = 1",
      nums,
    )
    columnar shouldBe List(
      Vector(Cell.Int32(16), Cell.Int32(42), Cell.Float64(Double.PositiveInfinity)),
    )
  }

  "CAST" should "still fail on a bad column value" in {
    val texts = Map(
      "texts" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2)),
          WideInput.strings("x", Array("42", "oops")),
        ),
        1,
      ),
    )
    refusedAtCollect("select cast(x as int) from texts where id = 2", "oops", texts)
  }

  "try_cast of a repeated-value dictionary column" should "parse each distinct entry once and null bad, out-of-range, and null rows" in {
    val texts = Map(
      "texts" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7)),
          WideInput.nullableStrings(
            "x",
            Array("42", "oops", "42", "12.5", "42", "3000000000", "unused"),
            Array(true, true, true, true, true, true, false),
          ),
        ),
        1,
      ),
    )
    val _ = agreePaths(
      "select try_cast(x as int), try_cast(x as bigint), try_cast(x as double), " +
        "try_cast(x as decimal(10, 2)) from texts order by id",
      List(
        Vector(Cell.Int32(42), Cell.Int64(42), Cell.Float64(42.0), Cell.Decimal(10, 2, 4200)),
        Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Null),
        Vector(Cell.Int32(42), Cell.Int64(42), Cell.Float64(42.0), Cell.Decimal(10, 2, 4200)),
        Vector(Cell.Int32(13), Cell.Int64(13), Cell.Float64(12.5), Cell.Decimal(10, 2, 1250)),
        Vector(Cell.Int32(42), Cell.Int64(42), Cell.Float64(42.0), Cell.Decimal(10, 2, 4200)),
        Vector(Cell.Null, Cell.Int64(3000000000L), Cell.Float64(3.0e9), Cell.Null),
        Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Null),
      ),
      texts,
    )
  }
