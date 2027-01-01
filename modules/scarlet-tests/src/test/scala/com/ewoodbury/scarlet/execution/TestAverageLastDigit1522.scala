package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1522. A grouped decimal average divides the exact sum once, so the double is the
 * closest one to the quotient. TPC-DS q7's coupon average is 298.42 / 3, q26's list price is
 * 256.79 / 3, and q18's net-profit total is -316530.41 / 1318. Casting the sum to double and then
 * dividing moves the last digit of each. An ungrouped `avg` still does that second rounding,
 * because that is the digit DuckDB returns without `GROUP BY`.
 */
final class TestAverageLastDigit1522 extends AnyFlatSpec with SqlQueryCheck:

  private val prices: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints(
        "g",
        Array(1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 5, 5, 5, 6),
      ),
      WideInput.nullableDecimals(
        "v",
        7,
        2,
        Array(
          10000L, 10000L, 9842L, 10000L, 10000L, 5679L, 5865L, 5865L, 5864L, 1234L, 5000L, 0L,
          5000L, 0L,
        ),
        Array(true, true, true, true, true, true, true, true, true, true, true, false, true, false),
      ),
    ),
    1,
  )

  private val coupon: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("g", Array(1, 1, 1)),
      WideInput.decimals("v", 7, 2, Array(10000L, 10000L, 9842L)),
    ),
    1,
  )

  private val counts: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("g", Array(1, 1, 1)),
      WideInput.ints("n", Array(40, 30, 30)),
    ),
    1,
  )

  private val profitValues: Array[Long] =
    val values = Array.fill(1318)(0L)
    values(0) = -7913260L
    values(1) = -7913260L
    values(2) = -7913260L
    values(3) = -7913261L
    values

  private val profit: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("g", Array.fill(1318)(1)),
      WideInput.decimals("v", 7, 2, profitValues),
    ),
    1,
  )

  private val priceRows: Map[String, Dataset[Row]] = Map("t" -> prices)
  private val couponRows: Map[String, Dataset[Row]] = Map("t" -> coupon)
  private val countRows: Map[String, Dataset[Row]] = Map("t" -> counts)
  private val profitRows: Map[String, Dataset[Row]] = Map("t" -> profit)

  "a grouped decimal average" should "divide the exact sum once" in {
    agreePaths(
      "select g, avg(v) from t group by g order by g",
      List(
        Vector(Cell.Int32(1), Cell.Float64(99.47333333333333)),
        Vector(Cell.Int32(2), Cell.Float64(85.59666666666666)),
        Vector(Cell.Int32(3), Cell.Float64(58.64666666666667)),
        Vector(Cell.Int32(4), Cell.Float64(12.34)),
        Vector(Cell.Int32(5), Cell.Float64(50.0)),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      priceRows,
    )
  }

  it should "use that same quotient for a rollup total" in {
    agreePaths(
      "select g, avg(v) from t group by rollup(g) order by g nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Float64(99.47333333333333)),
        Vector(Cell.Null, Cell.Float64(99.47333333333333)),
      ),
      couponRows,
    )
  }

  it should "keep the net-profit total of q18" in {
    agreePaths(
      "select avg(v) from t group by g",
      List(Vector(Cell.Float64(-240.15964339908953))),
      profitRows,
    )
  }

  "an ungrouped decimal average" should "keep DuckDB's second rounding" in {
    agreePaths(
      "select avg(v) from t",
      List(Vector(Cell.Float64(99.47333333333334))),
      couponRows,
    )
  }

  "an integer average" should "stay one division of the long sum" in {
    agreePaths(
      "select avg(n) from t group by g",
      List(Vector(Cell.Float64(33.333333333333336))),
      countRows,
    )
  }
