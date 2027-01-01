package com.ewoodbury.scarlet.execution

import java.math.BigInteger

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1491: `CAST` of a decimal, float, or double to `INTEGER` or `BIGINT`. A double
 * rounds half to even on the exact binary value and a decimal rounds half away from zero on the
 * exact value; either rounds first and then refuses a value that does not fit, naming the value
 * and the kind. `TRY_CAST` gives the same rounding and null instead of a refusal. Every case
 * agrees across optimize on and off, the row path, and DuckDB.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestCastToInteger1491 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def doublesInput: Map[String, Dataset[Row]] =
    Map(
      "doubles" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)),
          WideInput.nullableDoubles(
            "d",
            Array(
              2.5,
              -2.5,
              3.5,
              -3.5,
              0.5,
              -0.5,
              1.5,
              0.49999999999999994,
              0.5000000000000001,
              2.4999999999999996,
              2147483647.0,
              -2147483648.0,
              0.0,
            ),
            Array(true, true, true, true, true, true, true, true, true, true, true, true, false),
          ),
        ),
        1,
      ),
    )

  private val doubleInts: List[Int] =
    List(2, -2, 4, -4, 0, 0, 2, 0, 1, 2, 2147483647, -2147483648)

  private def doubleExpected(ints: Boolean): List[Vector[Cell]] =
    doubleInts.zipWithIndex.map { case (value, i) =>
      if ints then Vector(Cell.Int32(i + 1), Cell.Int32(value))
      else Vector(Cell.Int32(i + 1), Cell.Int64(value.toLong))
    } ++ List(Vector(Cell.Int32(13), Cell.Null))

  "cast of a double to int" should "round half to even, both sides of zero" in {
    agreePaths("select k, cast(d as int) as v from doubles order by k", doubleExpected(true), doublesInput) should include(
      "WideCompute",
    )
  }

  it should "round half to even to bigint" in {
    agreePaths("select k, cast(d as bigint) as v from doubles order by k", doubleExpected(false), doublesInput) should include(
      "WideCompute",
    )
  }

  "cast of a double just past the last int" should "refuse, and round into bigint" in {
    val input = Map(
      "edge" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("k", Array(1)), WideInput.doubles("d", Array(2147483647.5))),
        1,
      ),
    )
    refusedAtCollect("select cast(d as int) from edge", "INT32", input)
    agreePaths(
      "select cast(d as bigint) as v from edge",
      List(Vector(Cell.Int64(2147483648L))),
      input,
    ) should include("WideCompute")
  }

  it should "refuse the first double past the last long" in {
    val input = Map(
      "edge" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("k", Array(1)), WideInput.doubles("d", Array(9223372036854775807.0))),
        1,
      ),
    )
    refusedAtCollect("select cast(d as bigint) from edge", "INT64", input)
  }

  "cast of a float to int" should "round half to even" in {
    val input = Map(
      "floats" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6)),
          WideInput.nullableFloats(
            "f",
            Array(2.5f, -2.5f, 3.5f, 0.5f, -0.5f, 0.0f),
            Array(true, true, true, true, true, false),
          ),
        ),
        1,
      ),
    )
    agreePaths(
      "select k, cast(f as int) as v from floats order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(2)),
        Vector(Cell.Int32(2), Cell.Int32(-2)),
        Vector(Cell.Int32(3), Cell.Int32(4)),
        Vector(Cell.Int32(4), Cell.Int32(0)),
        Vector(Cell.Int32(5), Cell.Int32(0)),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      input,
    ) should include("WideCompute")
    agreePaths(
      "select k, cast(f as bigint) as v from floats order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int64(-2L)),
        Vector(Cell.Int32(3), Cell.Int64(4L)),
        Vector(Cell.Int32(4), Cell.Int64(0L)),
        Vector(Cell.Int32(5), Cell.Int64(0L)),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      input,
    ) should include("WideCompute")
  }

  private def decimalsInput: Map[String, Dataset[Row]] =
    Map(
      "decimals" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7)),
          WideInput.nullableDecimals(
            "p",
            12,
            2,
            Array(250L, -250L, 350L, -350L, 50L, -50L, 0L),
            Array(true, true, true, true, true, true, false),
          ),
        ),
        1,
      ),
    )

  "cast of a decimal to int" should "round half away from zero" in {
    agreePaths(
      "select k, cast(p as int) as v from decimals order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(3)),
        Vector(Cell.Int32(2), Cell.Int32(-3)),
        Vector(Cell.Int32(3), Cell.Int32(4)),
        Vector(Cell.Int32(4), Cell.Int32(-4)),
        Vector(Cell.Int32(5), Cell.Int32(1)),
        Vector(Cell.Int32(6), Cell.Int32(-1)),
        Vector(Cell.Int32(7), Cell.Null),
      ),
      decimalsInput,
    ) should include("WideCompute")
  }

  it should "keep the last int and refuse the first that does not fit" in {
    val fits = Map(
      "one" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("k", Array(1)), WideInput.decimals("p", 12, 2, Array(214748364700L))),
        1,
      ),
    )
    agreePaths(
      "select cast(p as int) as v from one",
      List(Vector(Cell.Int32(2147483647))),
      fits,
    ) should include("WideCompute")
    val over = Map(
      "one" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("k", Array(1)), WideInput.decimals("p", 12, 2, Array(214748364800L))),
        1,
      ),
    )
    refusedAtCollect("select cast(p as int) from one", "INT32", over)
    agreePaths(
      "select cast(p as bigint) as v from one",
      List(Vector(Cell.Int64(2147483648L))),
      over,
    ) should include("WideCompute")
  }

  private def wideTable(precision: Int, scale: Int, unscaled: Vector[BigInteger]): Map[String, Dataset[Row]] =
    val mask = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE)
    // The low half is an unsigned bit pattern, so it wraps into a signed long.
    val parts = unscaled.map { value =>
      (value.shiftRight(64).longValueExact, value.and(mask).longValue)
    }
    Map(
      "wide" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", unscaled.indices.map(_ + 1).toArray),
          WideInput.ownedWideDecimals(
            "w",
            precision,
            scale,
            parts.map(_._1).toArray,
            parts.map(_._2).toArray,
            unscaled.indices.map(_ => true).toArray,
          ),
        ),
        1,
      ),
    )

  "cast of a 38-digit decimal to int" should "round half away from zero" in {
    val input = wideTable(38, 1, Vector(BigInteger.valueOf(25), BigInteger.valueOf(-25), BigInteger.valueOf(35)))
    agreePaths(
      "select k, cast(w as int) as v from wide order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(3)),
        Vector(Cell.Int32(2), Cell.Int32(-3)),
        Vector(Cell.Int32(3), Cell.Int32(4)),
      ),
      input,
    ) should include("WideCompute")
  }

  it should "refuse a value that rounds past the last int" in {
    val input = wideTable(38, 1, Vector(BigInteger.valueOf(21474836475L)))
    refusedAtCollect("select cast(w as int) from wide", "INT32", input)
    agreePaths(
      "select cast(w as bigint) as v from wide",
      List(Vector(Cell.Int64(2147483648L))),
      input,
    ) should include("WideCompute")
  }

  it should "keep the last and first long and refuse past them" in {
    val last = wideTable(38, 0, Vector(BigInteger.valueOf(Long.MaxValue)))
    agreePaths(
      "select cast(w as bigint) as v from wide",
      List(Vector(Cell.Int64(Long.MaxValue))),
      last,
    ) should include("WideCompute")
    val first = wideTable(38, 0, Vector(BigInteger.valueOf(Long.MinValue)))
    agreePaths(
      "select cast(w as bigint) as v from wide",
      List(Vector(Cell.Int64(Long.MinValue))),
      first,
    ) should include("WideCompute")
    val over = wideTable(38, 0, Vector(BigInteger.valueOf(Long.MaxValue).add(BigInteger.ONE)))
    refusedAtCollect("select cast(w as bigint) from wide", "INT64", over)
  }

  "cast of a NaN or an infinity to an integer" should "refuse, and try_cast gives null" in {
    val input = Map(
      "specials" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.doubles("d", Array(Double.NaN, Double.PositiveInfinity, Double.NegativeInfinity)),
        ),
        1,
      ),
    )
    refusedAtCollect("select cast(d as int) from specials", "INT32", input)
    refusedAtCollect("select cast(d as bigint) from specials", "INT64", input)
    agreePaths(
      "select k, try_cast(d as int) as v from specials order by k",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
      ),
      input,
    ) should include("WideCompute")
  }

  "try_cast of a decimal to int" should "round half away from zero" in {
    agreePaths(
      "select k, try_cast(p as int) as v from decimals order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(3)),
        Vector(Cell.Int32(2), Cell.Int32(-3)),
        Vector(Cell.Int32(3), Cell.Int32(4)),
        Vector(Cell.Int32(4), Cell.Int32(-4)),
        Vector(Cell.Int32(5), Cell.Int32(1)),
        Vector(Cell.Int32(6), Cell.Int32(-1)),
        Vector(Cell.Int32(7), Cell.Null),
      ),
      decimalsInput,
    ) should include("WideCompute")
  }

  "try_cast of a double to int" should "round half to even" in {
    agreePaths("select k, try_cast(d as int) as v from doubles order by k", doubleExpected(true), doublesInput) should include(
      "WideCompute",
    )
  }

  "a cast in a filter" should "round before comparing" in {
    agreePaths(
      "select k from doubles where cast(d as int) >= 2 order by k",
      List(1, 3, 7, 10, 11).map(k => Vector(Cell.Int32(k))),
      doublesInput,
    ) should include("WideCompute")
  }

  "a cast in a grouping key" should "group by the rounded value" in {
    agreePaths(
      "select cast(d as int) as v, count(*) as n from doubles group by v order by v",
      List(
        Vector(Cell.Int32(-2147483648), Cell.Int64(1L)),
        Vector(Cell.Int32(-4), Cell.Int64(1L)),
        Vector(Cell.Int32(-2), Cell.Int64(1L)),
        Vector(Cell.Int32(0), Cell.Int64(3L)),
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(2), Cell.Int64(3L)),
        Vector(Cell.Int32(4), Cell.Int64(1L)),
        Vector(Cell.Int32(2147483647), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      doublesInput,
    ) should include("WideCompute")
  }

  "a cast as a join key" should "match on the rounded value" in {
    val input = doublesInput + ("keys" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(2, 4, 0))),
      1,
    ))
    agreePaths(
      "select d.k, cast(d.d as int) as v from doubles d join keys on cast(d.d as int) = keys.k order by d.k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Int32(4)),
        Vector(Cell.Int32(5), Cell.Int32(0)),
        Vector(Cell.Int32(6), Cell.Int32(0)),
        Vector(Cell.Int32(7), Cell.Int32(2)),
        Vector(Cell.Int32(8), Cell.Int32(0)),
        Vector(Cell.Int32(10), Cell.Int32(2)),
      ),
      input,
    ) should include("WideCompute")
  }

  "a cast of a decimal sum" should "round the sum, like TPC-DS q54" in {
    agreePaths(
      "select cast(sum(p) as int) as v from decimals",
      List(Vector(Cell.Int32(0))),
      decimalsInput,
    ) should include("WideCompute")
    val prices = Map(
      "prices" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2)),
          WideInput.decimals("p", 12, 2, Array(250L, 350L)),
        ),
        1,
      ),
    )
    agreePaths(
      "select cast(sum(p) as int) as v from prices",
      List(Vector(Cell.Int32(6))),
      prices,
    ) should include("WideCompute")
    agreePaths(
      "select cast(p * 2 as int) as v from prices order by k",
      List(Vector(Cell.Int32(5)), Vector(Cell.Int32(7))),
      prices,
    ) should include("WideCompute")
  }

  "cast literals" should "round decimal literals half away and double literals half to even" in {
    val cell = (sql: String) =>
      rows(sql, doublesInput, optimize = true)._1.headOption
        .map(_.headOption)
        .getOrElse(fail(s"$sql gave no row"))
    cell("select cast(2.5 as int) from doubles where k = 1") shouldBe Some(Cell.Int32(3))
    cell("select cast(-2.5 as int) from doubles where k = 1") shouldBe Some(Cell.Int32(-3))
    cell("select cast(3.5 as int) from doubles where k = 1") shouldBe Some(Cell.Int32(4))
    cell("select cast(2.5 as bigint) from doubles where k = 1") shouldBe Some(Cell.Int64(3L))
    cell("select cast(2.5::double as int) from doubles where k = 1") shouldBe Some(Cell.Int32(2))
    cell("select cast(-2.5::double as int) from doubles where k = 1") shouldBe Some(Cell.Int32(-2))
    cell("select cast(3.5::double as int) from doubles where k = 1") shouldBe Some(Cell.Int32(4))
  }
