package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, WideInput}

/**
 * EXTRACT of a typed date, timestamp, or time, and averages that DuckDB returns as doubles.
 *
 * Date and timestamp parts use the same calendar readers as an int32 day and an int64 epoch. A
 * timestamp is microseconds. Hour, minute, and second of a time are the clock. Year of a time,
 * decade and minute of an int32 stay refused, and date_trunc of a timestamp floors to its minute.
 * A decimal average and a `sum / literal` or `(literal * sum) / sum` are floats. An integer
 * average sums each value as a float. `sum` of those same integers still wraps, including a sum
 * that follows the average.
 */
class TestSqlTypedExtractAvg extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val calendarParts = Vector(
    "year",
    "month",
    "day",
    "hour",
    "minute",
    "second",
    "dow",
    "doy",
    "quarter",
    "week",
    "isodow",
    "isoyear",
  )

  "extract of a date" should "read each supported part, including null and pre-1970" in {
    val sql = selectParts("d", "days", calendarParts)
    val expected = List(
      row(1, 1970, 1, 1, 0, 0, 0, 4, 1, 1, 1, 4, 1970),
      missing(2, calendarParts.size),
      row(3, 1969, 12, 31, 0, 0, 0, 3, 365, 4, 1, 3, 1970),
      row(4, 1995, 9, 15, 0, 0, 0, 5, 258, 3, 37, 5, 1995),
    )
    val (columnar, shape) = duckPaths(sql, days)
    columnar shouldBe expected
    shape should include("WideCompute")
  }

  "extract of a timestamp" should "floor microseconds and keep a null" in {
    val sql = selectParts("ts", "stamps", calendarParts)
    val expected = List(
      row(1, 1995, 9, 15, 13, 45, 7, 5, 258, 3, 37, 5, 1995),
      missing(2, calendarParts.size),
      row(3, 1969, 12, 31, 23, 59, 59, 3, 365, 4, 1, 3, 1970),
      row(4, 1970, 1, 1, 0, 0, 0, 4, 1, 1, 1, 4, 1970),
      row(5, 1995, 9, 15, 23, 59, 58, 5, 258, 3, 37, 5, 1995),
    )
    val (columnar, shape) = duckPaths(sql, stamps)
    columnar shouldBe expected
    shape should include("WideCompute")
  }

  "extract of a time" should "read the clock and keep a null" in {
    val sql = selectParts("t", "clocks", Vector("hour", "minute", "second"))
    val expected = List(
      row(1, 13, 45, 7),
      missing(2, 3),
      row(3, 0, 0, 0),
      row(4, 23, 59, 59),
    )
    val (columnar, shape) = duckPaths(sql, clocks)
    columnar shouldBe expected
    shape should include("WideCompute")
  }

  it should "refuse a calendar part" in {
    Vector("year", "month", "day", "dow", "doy", "quarter", "week", "isodow", "isoyear")
      .foreach { part =>
        refused(s"select extract($part from t) from clocks", s"$part of Time", clocks)
      }
  }

  "extract decade of a date" should "name the node" in {
    refused("select extract(decade from d) from days", "EXTRACT", days)
  }

  "date_trunc of a timestamp" should "floor to the minute and keep nulls" in {
    val sql = "select k, date_trunc('minute', ts) as m from stamps order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Timestamp(micros("1995-09-15 13:45:00"))),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Timestamp(micros("1969-12-31 23:59:00"))),
      Vector(Cell.Int32(4), Cell.Timestamp(micros("1970-01-01 00:00:00"))),
      Vector(Cell.Int32(5), Cell.Timestamp(micros("1995-09-15 23:59:00"))),
    )
    val (columnar, shape) = samePaths(sql, stamps)
    columnar shouldBe expected
    shape should include("WideCompute")
    val groupedSql =
      """select date_trunc('minute', ts) as m, count(*) as c
        |from stamps group by date_trunc('minute', ts) order by m""".stripMargin
    val (grouped, _) = samePaths(groupedSql, stamps)
    grouped shouldBe List(
      Vector(Cell.Timestamp(micros("1969-12-31 23:59:00")), Cell.Int64(1L)),
      Vector(Cell.Timestamp(micros("1970-01-01 00:00:00")), Cell.Int64(1L)),
      Vector(Cell.Timestamp(micros("1995-09-15 13:45:00")), Cell.Int64(1L)),
      Vector(Cell.Timestamp(micros("1995-09-15 23:59:00")), Cell.Int64(1L)),
      Vector(Cell.Null, Cell.Int64(1L)),
    )
  }

  "extract minute of an int32" should "stay refused" in {
    val ints = Map(
      "t" -> DatasetPlans.ofColumns(Vector(WideInput.ints("n", Array(1))), 1),
    )
    refused("select extract(minute from n) from t", "minute of Int32", ints)
  }

  "a decimal average" should "match DuckDB's double, including nulls" in {
    val mixed = prices(Array(100L, 100L, 200L), Array(true, true, true))
    val mean = java.math.BigDecimal
      .valueOf(400L, 2)
      .divide(java.math.BigDecimal.valueOf(3L), java.math.MathContext.DECIMAL128)
      .doubleValue()
    val (columnar, shape) = duckPaths("select avg(price) as average from t", mixed)
    columnar shouldBe List(Vector(Cell.Float64(mean)))
    shape should include("WideCompute")
    val absent = prices(Array(0L, 0L), Array(false, false))
    val (empty, _) = duckPaths("select avg(price) as average from t", absent)
    empty shouldBe List(Vector(Cell.Null))
    val grouped =
      """select id, avg(price) as average
        |from t
        |group by id
        |order by id""".stripMargin
    val groups = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 1, 2)),
          WideInput.nullableDecimals(
            "price",
            15,
            2,
            Array(100L, 200L, 0L),
            Array(true, true, false),
          ),
        ),
        1,
      ),
    )
    val (byId, _) = duckPaths(grouped, groups)
    byId shouldBe List(
      Vector(Cell.Int32(1), Cell.Float64(1.5)),
      Vector(Cell.Int32(2), Cell.Null),
    )
  }

  "a promo share and a sum divided by seven" should "match DuckDB's double" in {
    val promo = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.strings("kind", Array("P", "B")),
          WideInput.decimals("price", 15, 2, Array(1000L, 1000L)),
        ),
        1,
      ),
    )
    val share =
      """select 100.00 * sum(case when kind = 'P' then price else 0 end) / sum(price) as promo
        |from t""".stripMargin
    val (shared, _) = duckPaths(share, promo)
    shared shouldBe List(Vector(Cell.Float64(50.0)))
    val yearly = prices(Array(7000L), Array(true))
    val (divided, _) = duckPaths("select sum(price) / 7.0 as avg_yearly from t", yearly)
    divided shouldBe List(Vector(Cell.Float64(10.0)))
  }

  "an average past 2^53" should "sum floats and leave the long sum wrapping" in {
    val three = longs(4611686018427387904L, 4611686018427387904L, 4611686018427387904L)
    val (bothMeasures, _) = samePaths("select sum(n), avg(n) from t", three)
    bothMeasures shouldBe List(
      Vector(Cell.Int64(-4611686018427387904L), Cell.Float64(4611686018427387904.0)),
    )
    val (averaged, shape) = duckPaths("select avg(n) from t", three)
    averaged shouldBe List(Vector(Cell.Float64(4611686018427387904.0)))
    shape should include("WideCompute")
    val odd = longs(9007199254740993L, 9007199254740993L)
    val (rounded, _) = duckPaths("select avg(n) from t", odd)
    rounded shouldBe List(Vector(Cell.Float64(9007199254740992.0)))
  }

  "an integer average" should "leave each later sum on its own column" in {
    val line = Map(
      "line" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("q", Array(3, 5)),
          WideInput.longs("p", Array(10L, 30L)),
          WideInput.longs("d", Array(0L, 0L)),
          WideInput.longs("tax", Array(1L, 0L)),
        ),
        1,
      ),
    )
    val sql =
      """select sum(q), avg(q), sum(p), sum(p * (1 - d)),
        |sum(p * (1 - d) * (1 + tax)), avg(p) from line""".stripMargin
    val (cells, _) = samePaths(sql, line)
    cells shouldBe List(
      Vector(
        Cell.Int64(8L),
        Cell.Float64(4.0),
        Cell.Int64(40L),
        Cell.Int64(40L),
        Cell.Int64(50L),
        Cell.Float64(20.0),
      ),
    )
    val (leading, _) = samePaths("select avg(q), sum(p), sum(q) from line", line)
    leading shouldBe List(Vector(Cell.Float64(4.0), Cell.Int64(40L), Cell.Int64(8L)))
  }

  private def selectParts(column: String, table: String, parts: Vector[String]): String =
    val fields = parts.map(part => s"extract($part from $column) as $part").mkString(", ")
    s"select k, $fields from $table order by k"

  private def row(k: Int, parts: Int*): Vector[Cell] =
    Cell.Int32(k) +: parts.toVector.map(part => Cell.Int32(part))

  private def missing(k: Int, width: Int): Vector[Cell] =
    Cell.Int32(k) +: Vector.fill(width)(Cell.Null)

  private def days: Map[String, Dataset[Row]] =
    Map(
      "days" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.nullableDates(
            "d",
            Array(day("1970-01-01"), 0, day("1969-12-31"), day("1995-09-15")),
            Array(true, false, true, true),
          ),
        ),
        1,
      ),
    )

  private def stamps: Map[String, Dataset[Row]] =
    Map(
      "stamps" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5)),
          WideInput.nullableTimestamps(
            "ts",
            Array(
              micros("1995-09-15 13:45:07"),
              0L,
              micros("1969-12-31 23:59:59"),
              micros("1970-01-01 00:00:00.000001"),
              micros("1995-09-15 23:59:58.000001"),
            ),
            Array(true, false, true, true, true),
          ),
        ),
        1,
      ),
    )

  private def clocks: Map[String, Dataset[Row]] =
    Map(
      "clocks" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.nullableTimes(
            "t",
            Array(time("13:45:07"), 0L, time("00:00:00.000001"), time("23:59:59")),
            Array(true, false, true, true),
          ),
        ),
        1,
      ),
    )

  private def prices(values: Array[Long], present: Array[Boolean]): Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(WideInput.nullableDecimals("price", 15, 2, values, present)),
        1,
      ),
    )

  private def longs(values: Long*): Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(WideInput.longs("n", values.toArray)),
        1,
      ),
    )

  private def day(text: String): Int =
    DateRule.parseDay(text).getOrElse(sys.error(text))

  private def micros(text: String): Long =
    DateRule.parseMicros(text).getOrElse(sys.error(text))

  private def time(text: String): Long =
    DateRule.parseTime(text).getOrElse(sys.error(text))
