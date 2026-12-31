package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * SQL over TIME columns: bare `HH:MM:SS[.ffffff]` strings fold to [[ColumnLiteral.Time]] beside a
 * Time column, CAST parses and formats the text form, and comparisons, BETWEEN, IN, ORDER BY,
 * GROUP BY, equi-joins, min, max, and count(distinct) run on microseconds since midnight. Results
 * match optimize off and the row path. A null key still forms no group, and a scalar min, max, or
 * sum of Time still names its aggregate.
 */
class TestSqlTime extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val events: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1, 1, 2, 2, 3)),
      WideInput.nullableTimes(
        "t",
        Array(
          43_200_000_000L, 3_723_000_000L, 86_399_999_999L, 3_723_500_000L, 0L,
        ),
        Array(true, true, true, true, false),
      ),
    ),
    1,
  )

  private val pairs: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k2", Array(1, 2, 3)),
      WideInput.times(
        "t2",
        Array(3_723_000_000L, 86_399_999_999L, 0L),
      ),
    ),
    1,
  )

  private val castTable: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1, 2, 3, 4)),
      WideInput.nullableStrings(
        "s",
        Array("01:02:03", "23:59:59.999999", "00:00:00.5", ""),
        Array(true, true, true, false),
      ),
    ),
    1,
  )

  private val badTable: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1)),
      WideInput.strings("bad", Array("25:00:00")),
    ),
    1,
  )

  private val days: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1, 2)),
      WideInput.dates("d", Array(0, 5)),
    ),
    1,
  )

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "events" -> events,
      "pairs" -> pairs,
      "castTable" -> castTable,
      "badTable" -> badTable,
      "days" -> days,
    )

  "a time literal beside a time column" should "compare in microseconds since midnight" in {
    samePaths("select k, t from events where t >= '12:00:00' order by k, t", tables)._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Time(43_200_000_000L)),
        Vector(Cell.Int32(2), Cell.Time(86_399_999_999L)),
      )
    samePaths("select k from events where t = '01:02:03' order by k", tables)._1 shouldBe
      List(Vector(Cell.Int32(1)))
    samePaths("select k from events where t = '01:02:03.500000' order by k", tables)._1 shouldBe
      List(Vector(Cell.Int32(2)))
    samePaths(
      "select k, t from events where t < '01:02:03.500000' order by k, t",
      tables,
    )._1 shouldBe
      List(Vector(Cell.Int32(1), Cell.Time(3_723_000_000L)))
    samePaths("select k, t from events where t != '12:00:00' order by k, t", tables)._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Time(3_723_000_000L)),
        Vector(Cell.Int32(2), Cell.Time(3_723_500_000L)),
        Vector(Cell.Int32(2), Cell.Time(86_399_999_999L)),
      )
  }

  it should "combine with AND, OR, and NOT" in {
    samePaths(
      "select k from events where t > '12:00:00' and k = 2 order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(2)))
    samePaths(
      "select k, t from events where t = '12:00:00' or k = 3 order by k, t",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Time(43_200_000_000L)),
        Vector(Cell.Int32(3), Cell.Null),
      )
    samePaths(
      "select k, t from events where not (t >= '12:00:00') order by k, t",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Time(3_723_000_000L)),
        Vector(Cell.Int32(2), Cell.Time(3_723_500_000L)),
      )
  }

  "a malformed time literal" should "name its text" in {
    refused(
      "select k from events where t > '25:00:00' order by k",
      "25:00:00 is not a time",
      tables,
    )
    refused(
      "select k from events where t > '12:60:00' order by k",
      "12:60:00 is not a time",
      tables,
    )
    refused(
      "select k from events where t > '1:02:03' order by k",
      "1:02:03 is not a time",
      tables,
    )
  }

  "a cross-kind literal" should "be refused" in {
    refused(
      "select k from events where t > '1970-01-02' order by k",
      "does not apply",
      tables,
    )
    refused(
      "select k from days where d > '12:00:00' order by k",
      "does not apply",
      tables,
    )
    refused("select k from events where t > 3 order by k", "Time is not supported", tables)
  }

  "BETWEEN on a time column" should "keep the inclusive span" in {
    samePaths(
      "select k, t from events where t between '01:02:03' and '12:00:00' order by k, t",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Time(3_723_000_000L)),
        Vector(Cell.Int32(1), Cell.Time(43_200_000_000L)),
        Vector(Cell.Int32(2), Cell.Time(3_723_500_000L)),
      )
    samePaths(
      "select k, t from events where t not between '01:02:03' and '12:00:00' order by k, t",
      tables,
    )._1 shouldBe
      List(Vector(Cell.Int32(2), Cell.Time(86_399_999_999L)))
    samePaths(
      "select k from events where t between '01:02:03' and null order by k",
      tables,
    )._1 shouldBe List.empty[Vector[Cell]]
    samePaths(
      "select k, t from events where t between cast('01:02:03' as time) and cast('12:00:00' as time) order by k, t",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Time(3_723_000_000L)),
        Vector(Cell.Int32(1), Cell.Time(43_200_000_000L)),
        Vector(Cell.Int32(2), Cell.Time(3_723_500_000L)),
      )
  }

  "IN on a time column" should "keep the listed members" in {
    samePaths(
      "select k, t from events where t in ('12:00:00', '23:59:59.999999') order by k, t",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Time(43_200_000_000L)),
        Vector(Cell.Int32(2), Cell.Time(86_399_999_999L)),
      )
    samePaths(
      "select k from events where t in ('01:02:03', null) order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1)))
    samePaths(
      "select k from events where t in (cast('01:02:03.500000' as time)) order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(2)))
  }

  it should "refuse a string IN item that is not a time" in {
    refused(
      "select k from events where t in ('nope') order by k",
      "nope is not a time",
      tables,
    )
  }

  it should "apply after a conjunct and read a subquery" in {
    samePaths(
      "select k, t from events where t in ('01:02:03', '23:59:59.999999') and k = 2 order by k, t",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(2), Cell.Time(86_399_999_999L)))
    samePaths(
      "select k, t from events where t in (select t2 from pairs) order by k, t",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Time(3_723_000_000L)),
        Vector(Cell.Int32(2), Cell.Time(86_399_999_999L)),
      )
    samePaths(
      "select k from events a where exists (select 1 from pairs b where b.t2 = a.t) order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
  }

  "ORDER BY on a time column" should "order microseconds, nulls last" in {
    samePaths("select k, t from events order by t", tables)._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Time(3_723_000_000L)),
        Vector(Cell.Int32(2), Cell.Time(3_723_500_000L)),
        Vector(Cell.Int32(1), Cell.Time(43_200_000_000L)),
        Vector(Cell.Int32(2), Cell.Time(86_399_999_999L)),
        Vector(Cell.Int32(3), Cell.Null),
      )
    samePaths("select k, t from events order by t desc", tables)._1 shouldBe
      List(
        Vector(Cell.Int32(2), Cell.Time(86_399_999_999L)),
        Vector(Cell.Int32(1), Cell.Time(43_200_000_000L)),
        Vector(Cell.Int32(2), Cell.Time(3_723_500_000L)),
        Vector(Cell.Int32(1), Cell.Time(3_723_000_000L)),
        Vector(Cell.Int32(3), Cell.Null),
      )
  }

  "GROUP BY on a time column" should "group microseconds, a null key forming its own group" in {
    samePaths("select t, count(*) as c from events group by t order by t", tables)._1 shouldBe
      List(
        Vector(Cell.Time(3_723_000_000L), Cell.Int64(1)),
        Vector(Cell.Time(3_723_500_000L), Cell.Int64(1)),
        Vector(Cell.Time(43_200_000_000L), Cell.Int64(1)),
        Vector(Cell.Time(86_399_999_999L), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      )
    samePaths(
      "select k, min(t) as mn, max(t) as mx from events group by k order by k",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Time(3_723_000_000L), Cell.Time(43_200_000_000L)),
        Vector(Cell.Int32(2), Cell.Time(3_723_500_000L), Cell.Time(86_399_999_999L)),
        Vector(Cell.Int32(3), Cell.Null, Cell.Null),
      )
    samePaths(
      "select k, count(distinct t) as c from events group by k order by k",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Int64(2)),
        Vector(Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Int64(0)),
      )
  }

  it should "filter with HAVING" in {
    samePaths(
      "select t, count(*) as c from events group by t having count(*) >= 1 order by t",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Time(3_723_000_000L), Cell.Int64(1)),
        Vector(Cell.Time(3_723_500_000L), Cell.Int64(1)),
        Vector(Cell.Time(43_200_000_000L), Cell.Int64(1)),
        Vector(Cell.Time(86_399_999_999L), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      )
  }

  it should "filter a time key with HAVING" in {
    samePaths(
      "select t, count(*) as c from events group by t having t > '12:00:01' order by t",
      tables,
    )._1 shouldBe List(Vector(Cell.Time(86_399_999_999L), Cell.Int64(1)))
  }

  "a scalar aggregate" should "count distinct and present time values" in {
    scalarValue("select count(distinct t) as c from events", tables) shouldBe 4L
    scalarValue("select count(t) as c from events", tables) shouldBe 4L
  }

  it should "agree on a time min or max and refuse a time sum" in {
    samePaths("select min(t) as mn from events", tables)._1 shouldBe
      List(Vector(Cell.Time(3_723_000_000L)))
    samePaths("select max(t) as mx from events", tables)._1 shouldBe
      List(Vector(Cell.Time(86_399_999_999L)))
    refused("select sum(t) as s from events", "sum of Time is not supported", tables)
  }

  "a join on a time key" should "match microseconds" in {
    samePaths(
      "select a.k as kk, b.k2 as jj from events a join pairs b on a.t = b.t2 order by kk, jj",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(2)),
      )
  }

  "a time CAST" should "parse strings into microseconds" in {
    samePaths("select k, cast(s as time) as t from castTable order by k", tables)._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Time(3_723_000_000L)),
        Vector(Cell.Int32(2), Cell.Time(86_399_999_999L)),
        Vector(Cell.Int32(3), Cell.Time(500_000L)),
        Vector(Cell.Int32(4), Cell.Null),
      )
  }

  it should "format times as text and keep the identity cast" in {
    samePaths("select t, cast(t as varchar) as txt from events order by t", tables)._1 shouldBe
      List(
        Vector(Cell.Time(3_723_000_000L), Cell.Utf8("01:02:03")),
        Vector(Cell.Time(3_723_500_000L), Cell.Utf8("01:02:03.500000")),
        Vector(Cell.Time(43_200_000_000L), Cell.Utf8("12:00:00")),
        Vector(Cell.Time(86_399_999_999L), Cell.Utf8("23:59:59.999999")),
        Vector(Cell.Null, Cell.Null),
      )
    samePaths("select t, cast(t as time) as same from events order by t", tables)._1 shouldBe
      List(
        Vector(Cell.Time(3_723_000_000L), Cell.Time(3_723_000_000L)),
        Vector(Cell.Time(3_723_500_000L), Cell.Time(3_723_500_000L)),
        Vector(Cell.Time(43_200_000_000L), Cell.Time(43_200_000_000L)),
        Vector(Cell.Time(86_399_999_999L), Cell.Time(86_399_999_999L)),
        Vector(Cell.Null, Cell.Null),
      )
  }

  it should "refuse a number beside a time kind and a malformed string" in {
    refused(
      "select k, cast(k as time) as t from events order by k",
      "CAST is not supported",
      tables,
    )
    refused(
      "select k, cast(t as int) as t from events order by k",
      "CAST is not supported",
      tables,
    )
    refused(
      "select k2, cast('bad' as time) as t from pairs order by k2",
      "bad is not a time",
      tables,
    )
    refused(
      "select k2, cast('25:00:00' as time) as t from pairs order by k2",
      "25:00:00 is not a time",
      tables,
    )
    refusedAtCollect(
      "select k, cast(bad as time) as t from badTable order by k",
      "25:00:00 is not a TIME, expected HH:MM:SS[.ffffff]",
      tables,
    )
  }

  "a scalar subquery" should "compare a time column with a time cell" in {
    samePaths(
      "select k from events where t = (select t2 from pairs where k2 = 1) order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1)))
  }

  "a bare time string" should "fold to a time constant" in {
    samePaths("select k2, '01:02:03' as x from pairs order by k2", tables)._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Time(3_723_000_000L)),
        Vector(Cell.Int32(2), Cell.Time(3_723_000_000L)),
        Vector(Cell.Int32(3), Cell.Time(3_723_000_000L)),
      )
  }

  private def scalarValue(
      sql: String,
      input: Map[String, Dataset[Row]],
  ): Long =
    Sql.run(sql, input) match
      case QueryResult.Value(Some(value), _) => value
      case QueryResult.Value(None, _) => fail("expected a scalar")
      case QueryResult.Rows(_) => fail("expected a scalar")

end TestSqlTime
