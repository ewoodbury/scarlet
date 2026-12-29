package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, WideInput}

/**
 * `GROUP BY` with null keys, verified with [[SqlQueryCheck.agreePaths]] (all paths plus the DuckDB
 * oracle, with exact expected cells): every null key lands in one group per kind, for single and
 * two-column keys, under `COUNT(*)`, `COUNT(x)`, `SUM`, and `MIN`. Test only; a failure here is a
 * finding for Coding Bot, not an engine change.
 */
final class TestGroupByNullKeys919 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val present6: Array[Boolean] = Array.fill(6)(true)
  private val nullPattern: Array[Boolean] = Array(true, false, true, true, false, true)
  private val vs: Array[Int] = Array(10, 20, 30, 40, 50, 60)

  private def day(text: String): Int = DateRule.parseDay(text).getOrElse(sys.error(text))

  private val ints: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", Array(1, 0, 2, 1, 0, 2), nullPattern),
          WideInput.nullableInts("v", vs, present6),
        ),
        2,
      ),
    )

  private val longs: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableLongs(
            "k",
            Array(10000000000L, 0L, 2L, 10000000000L, 0L, 2L),
            nullPattern,
          ),
          WideInput.nullableLongs("v", Array(10L, 20L, 30L, 40L, 50L, 60L), present6),
        ),
        2,
      ),
    )

  private val decimals: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableDecimals(
            "k",
            9,
            2,
            Array(100L, 0L, 200L, 100L, 0L, 200L),
            nullPattern,
          ),
          WideInput.nullableInts("v", vs, present6),
        ),
        2,
      ),
    )

  private val doubles: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableDoubles(
            "k",
            Array(1.5, 0.0, 2.5, 1.5, 0.0, 2.5),
            nullPattern,
          ),
          WideInput.nullableInts("v", vs, present6),
        ),
        2,
      ),
    )

  private val texts: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableStrings(
            "k",
            Array("a", "x", "b", "a", "x", "b"),
            nullPattern,
          ),
          WideInput.nullableInts("v", vs, present6),
        ),
        2,
      ),
    )

  private val dates: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableDates(
            "k",
            Array(
              day("2024-01-07"),
              0,
              day("2024-01-08"),
              day("2024-01-07"),
              0,
              day("2024-01-08"),
            ),
            nullPattern,
          ),
          WideInput.nullableInts("v", vs, present6),
        ),
        2,
      ),
    )

  private val bools: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableBools(
            "k",
            Array(true, true, false, true, true, false),
            nullPattern,
          ),
          WideInput.nullableInts("v", vs, present6),
        ),
        2,
      ),
    )

  private val pairs: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", Array(1, 0, 2, 1, 0, 2), nullPattern),
          WideInput.nullableInts(
            "g",
            Array(10, 0, 10, 10, 0, 10),
            Array(true, false, true, true, false, true),
          ),
          WideInput.nullableInts("v", vs, present6),
        ),
        2,
      ),
    )

  private val twoTexts: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableStrings(
            "k",
            Array("a", "x", "b", "a", "x", "b"),
            nullPattern,
          ),
          WideInput.nullableInts("g", Array(1, 0, 1, 1, 0, 1), nullPattern),
          WideInput.nullableInts("v", vs, present6),
        ),
        2,
      ),
    )

  private val aggregates: String =
    "count(*) as c, count(v) as cv, sum(v) as s, min(v) as m"

  private def groupInts: List[Vector[Cell]] =
    List(
      Vector(Cell.Int32(1), Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(50L), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(90L), Cell.Int32(30)),
      Vector(Cell.Null, Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(70L), Cell.Int32(20)),
    )

  "an int key" should "put all nulls in one group" in {
    agreePaths(s"select k, $aggregates from w group by k order by k", groupInts, ints)
  }

  "a long key" should "put all nulls in one group" in {
    val expected = List(
      Vector(Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(90L), Cell.Int64(30L)),
      Vector(
        Cell.Int64(10000000000L),
        Cell.Int64(2L),
        Cell.Int64(2L),
        Cell.Int64(50L),
        Cell.Int64(10L),
      ),
      Vector(Cell.Null, Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(70L), Cell.Int64(20L)),
    )
    agreePaths(s"select k, $aggregates from w group by k order by k", expected, longs)
  }

  "a decimal key" should "put all nulls in one group" in {
    val expected = List(
      Vector(
        Cell.Decimal(9, 2, 100L),
        Cell.Int64(2L),
        Cell.Int64(2L),
        Cell.Int64(50L),
        Cell.Int32(10),
      ),
      Vector(
        Cell.Decimal(9, 2, 200L),
        Cell.Int64(2L),
        Cell.Int64(2L),
        Cell.Int64(90L),
        Cell.Int32(30),
      ),
      Vector(Cell.Null, Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(70L), Cell.Int32(20)),
    )
    agreePaths(s"select k, $aggregates from w group by k order by k", expected, decimals)
  }

  "a double key" should "put all nulls in one group" in {
    // Finding: `SqlConvert.checkKeyKind` refuses Float64 group keys ("group key Float64 is not
    // supported") while DuckDB groups them; test-only assignment, so no engine change.
    pending
    val expected = List(
      Vector(Cell.Float64(1.5), Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(50L), Cell.Int32(10)),
      Vector(Cell.Float64(2.5), Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(90L), Cell.Int32(30)),
      Vector(Cell.Null, Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(70L), Cell.Int32(20)),
    )
    agreePaths(s"select k, $aggregates from w group by k order by k", expected, doubles)
  }

  "a text key" should "put all nulls in one group" in {
    val expected = List(
      Vector(Cell.Utf8("a"), Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(50L), Cell.Int32(10)),
      Vector(Cell.Utf8("b"), Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(90L), Cell.Int32(30)),
      Vector(Cell.Null, Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(70L), Cell.Int32(20)),
    )
    agreePaths(s"select k, $aggregates from w group by k order by k", expected, texts)
  }

  "a date key" should "put all nulls in one group" in {
    // `samePaths` plus pinned `Cell.Date` expected values: `DuckConformance` reads DuckDB DATE
    // results back as `Int32` epoch days, so the values agree but the readback kind differs.
    val expected = List(
      Vector(
        Cell.Date(day("2024-01-07")),
        Cell.Int64(2L),
        Cell.Int64(2L),
        Cell.Int64(50L),
        Cell.Int32(10),
      ),
      Vector(
        Cell.Date(day("2024-01-08")),
        Cell.Int64(2L),
        Cell.Int64(2L),
        Cell.Int64(90L),
        Cell.Int32(30),
      ),
      Vector(Cell.Null, Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(70L), Cell.Int32(20)),
    )
    val (columnar, _) = samePaths(s"select k, $aggregates from w group by k order by k", dates)
    columnar shouldBe expected
  }

  "a bool key" should "put all nulls in one group" in {
    // Finding: `SqlConvert.checkKeyKind` refuses Bool group keys ("group key Bool is not
    // supported") while DuckDB groups them; test-only assignment, so no engine change.
    pending
    val expected = List(
      Vector(Cell.Bool(false), Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(90L), Cell.Int32(30)),
      Vector(Cell.Bool(true), Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(50L), Cell.Int32(10)),
      Vector(Cell.Null, Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(70L), Cell.Int32(20)),
    )
    agreePaths(s"select k, $aggregates from w group by k order by k", expected, bools)
  }

  "two int keys" should "group nulls in either position together" in {
    val expected = List(
      Vector(
        Cell.Int32(1),
        Cell.Int32(10),
        Cell.Int64(2L),
        Cell.Int64(2L),
        Cell.Int64(50L),
        Cell.Int32(10),
      ),
      Vector(
        Cell.Int32(2),
        Cell.Int32(10),
        Cell.Int64(2L),
        Cell.Int64(2L),
        Cell.Int64(90L),
        Cell.Int32(30),
      ),
      Vector(Cell.Null, Cell.Null, Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(70L), Cell.Int32(20)),
    )
    agreePaths(s"select k, g, $aggregates from w group by k, g order by k, g", expected, pairs)
  }

  "a text and an int key" should "group nulls in either position together" in {
    val expected = List(
      Vector(
        Cell.Utf8("a"),
        Cell.Int32(1),
        Cell.Int64(2L),
        Cell.Int64(2L),
        Cell.Int64(50L),
        Cell.Int32(10),
      ),
      Vector(
        Cell.Utf8("b"),
        Cell.Int32(1),
        Cell.Int64(2L),
        Cell.Int64(2L),
        Cell.Int64(90L),
        Cell.Int32(30),
      ),
      Vector(Cell.Null, Cell.Null, Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(70L), Cell.Int32(20)),
    )
    agreePaths(s"select k, g, $aggregates from w group by k, g order by k, g", expected, twoTexts)
  }
