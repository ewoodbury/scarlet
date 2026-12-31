package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, WideInput}

/**
 * DuckDB differential for `EXTRACT(field FROM x)` and `date_part('field', x)` over DATE and
 * TIMESTAMP columns with nulls, leap-day and year-boundary values (assignment 1360). Each
 * supported field is checked in a projection, a `WHERE` filter, a `GROUP BY` key and an `ORDER BY`
 * key through [[SqlQueryCheck.duckPaths]] (optimize on/off and the row path). `epoch` is refused
 * by Scarlet while DuckDB supports it; the refusal is pinned, not papered over.
 */
final class TestDifferentialDateParts1360 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "EXTRACT calendar fields of a date" should "match DuckDB, null included" in {
    val sql =
      """select k, extract(year from d), extract(quarter from d), extract(month from d),
        |extract(day from d), extract(dow from d), extract(doy from d) from w order by k""".stripMargin
    val expected = List(
      Vector(
        Cell.Int32(1),
        Cell.Int32(1969),
        Cell.Int32(4),
        Cell.Int32(12),
        Cell.Int32(31),
        Cell.Int32(3),
        Cell.Int32(365),
      ),
      Vector(
        Cell.Int32(2),
        Cell.Int32(2000),
        Cell.Int32(1),
        Cell.Int32(2),
        Cell.Int32(29),
        Cell.Int32(2),
        Cell.Int32(60),
      ),
      Vector(
        Cell.Int32(3),
        Cell.Int32(2024),
        Cell.Int32(4),
        Cell.Int32(12),
        Cell.Int32(31),
        Cell.Int32(2),
        Cell.Int32(366),
      ),
      Vector(
        Cell.Int32(4),
        Cell.Int32(1900),
        Cell.Int32(1),
        Cell.Int32(1),
        Cell.Int32(1),
        Cell.Int32(1),
        Cell.Int32(1),
      ),
      Vector(Cell.Int32(5), Cell.Null, Cell.Null, Cell.Null, Cell.Null, Cell.Null, Cell.Null),
    )
    val (columnar, _) = duckPaths(sql, tables, dates = Set("d"))
    columnar shouldBe expected
  }

  "date_part calendar fields of a date" should "match DuckDB" in {
    val sql =
      """select k, date_part('year', d), date_part('quarter', d), date_part('month', d),
        |date_part('day', d), date_part('dow', d), date_part('doy', d) from w order by k""".stripMargin
    val (columnar, _) = duckPaths(sql, tables, dates = Set("d"))
    val _ = columnar
  }

  "EXTRACT clock and week fields of a timestamp" should "match DuckDB" in {
    val sql =
      """select k, extract(hour from ts), extract(minute from ts), extract(second from ts),
        |extract(week from ts), extract(isodow from ts), extract(isoyear from ts) from w order by k""".stripMargin
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  "date_part clock fields of a timestamp" should "match DuckDB" in {
    val sql =
      """select k, date_part('hour', ts), date_part('minute', ts), date_part('second', ts),
        |date_part('week', ts), date_part('isodow', ts), date_part('isoyear', ts) from w order by k""".stripMargin
    val (columnar, _) = duckPaths(sql, tables)
    val _ = columnar
  }

  "EXTRACT in a WHERE filter" should "match DuckDB" in {
    val (columnar, _) = duckPaths(
      "select k from w where extract(year from d) = 2000 order by k",
      tables,
      dates = Set("d"),
    )
    val _ = columnar
    val (byMonth, _) = duckPaths(
      "select k from w where extract(month from ts) = 12 order by k",
      tables,
    )
    val _ = byMonth
  }

  "date_part in a WHERE filter" should "match DuckDB" in {
    val (columnar, _) = duckPaths(
      "select k from w where date_part('doy', d) > 300 order by k",
      tables,
      dates = Set("d"),
    )
    val _ = columnar
  }

  "EXTRACT as a GROUP BY key" should "match DuckDB" in {
    val (columnar, _) = duckPaths(
      "select extract(quarter from d) as q, count(*) from w group by q order by q nulls last",
      tables,
      dates = Set("d"),
    )
    val _ = columnar
  }

  "date_part as a GROUP BY key" should "match DuckDB" in {
    val (columnar, _) = duckPaths(
      "select date_part('year', ts) as y, count(*) from w group by y order by y nulls last",
      tables,
    )
    val _ = columnar
  }

  "EXTRACT as an ORDER BY key" should "match DuckDB" in {
    val (columnar, _) = duckPaths(
      "select k, extract(doy from ts) as doy from w order by doy desc, k",
      tables,
    )
    val _ = columnar
  }

  "date_part as an ORDER BY key" should "match DuckDB" in {
    val (columnar, _) = duckPaths(
      "select k, date_part('hour', ts) as h from w order by h asc nulls last, k",
      tables,
    )
    val _ = columnar
  }

  "extract(epoch from ts)" should "be refused while DuckDB supports it" in {
    refused("select extract(epoch from ts) from w order by k", "EXTRACT is not supported", tables)
  }

  "date_part('epoch', ts)" should "be refused while DuckDB supports it" in {
    refused("select date_part('epoch', ts) from w order by k", "not supported", tables)
  }

  "extract of an unknown field" should "be refused" in {
    refused("select extract(century from d) from w order by k", "EXTRACT is not supported", tables)
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5)),
          WideInput.nullableInts(
            "d",
            Array(day("1969-12-31"), day("2000-02-29"), day("2024-12-31"), day("1900-01-01"), 0),
            Array(true, true, true, true, false),
          ),
          WideInput.nullableTimestamps(
            "ts",
            Array(
              micros("2024-12-31 23:59:59"),
              micros("1969-12-31 00:00:00"),
              micros("2000-02-29 12:34:56"),
              micros("1900-01-01 01:02:03"),
              0L,
            ),
            Array(true, true, true, true, false),
          ),
        ),
        1,
      ),
    )

  private def day(text: String): Int =
    DateRule.parseDay(text).getOrElse(sys.error(text))

  private def micros(text: String): Long =
    DateRule.parseMicros(text).getOrElse(sys.error(text))
