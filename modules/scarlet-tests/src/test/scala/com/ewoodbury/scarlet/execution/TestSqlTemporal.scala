package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * SQL over DATE and TIMESTAMP columns: literals fold to the temporal kinds beside those columns,
 * CAST parses and formats the I/O text forms, and comparisons, BETWEEN, IN, ORDER BY, GROUP BY,
 * equi-joins, min, max, and count(distinct) run on days and microseconds. Results match optimize
 * off and the row path. The DuckDB oracle stores dates as ints, so temporal rows are pinned by
 * hand. The int32 day and int64 second date convention is unchanged, a null key still forms no
 * group, and a temporal scalar min, max, or sum still names its aggregate.
 */
class TestSqlTemporal extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val events: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1, 1, 2, 2, 3)),
      WideInput.nullableDates("d", Array(5, -2, 4, 0, 7), Array(true, true, true, false, true)),
      WideInput.nullableTimestamps(
        "ts",
        Array(8L, -4L, 2L, 1_500_000L, 0L),
        Array(true, true, true, true, false),
      ),
    ),
    1,
  )

  private val legacy: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1, 2, 3)),
      WideInput.ints("day", Array(5, 4, 7)),
      WideInput.longs("sec", Array(432000L, 345600L, 604800L)),
    ),
    1,
  )

  private val pairs: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k2", Array(1, 2, 3)),
      WideInput.dates("d2", Array(5, 4, 7)),
      WideInput.timestamps("ts2", Array(8L, 1_500_000L, 2L)),
    ),
    1,
  )

  private val castTable: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1, 2, 3, 4)),
      WideInput.nullableStrings(
        "s",
        Array("1970-01-02", "1969-12-30", "2020-01-02", ""),
        Array(true, true, true, false),
      ),
      WideInput.nullableStrings(
        "t",
        Array("1970-01-02 05:06:07", "1969-12-31T23:59:59.5", "2020-06-07T08:09:10", ""),
        Array(true, true, true, false),
      ),
      WideInput.nullableStrings(
        "bad",
        Array("not-a-date", "", "", ""),
        Array(true, false, false, false),
      ),
    ),
    1,
  )

  private def tables: Map[String, Dataset[Row]] =
    Map("events" -> events, "legacy" -> legacy, "pairs" -> pairs, "castTable" -> castTable)

  "a date literal beside a date column" should "compare in days" in {
    samePaths("select k, d from events where d > '1970-01-02' order by k", tables)._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Date(5)),
        Vector(Cell.Int32(2), Cell.Date(4)),
        Vector(Cell.Int32(3), Cell.Date(7)),
      )
    samePaths("select k from events where d >= '1970-01-05' order by k", tables)._1 shouldBe
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
    samePaths("select k from events where d < '1970-01-01' order by k", tables)._1 shouldBe
      List(Vector(Cell.Int32(1)))
    samePaths("select k from events where d = '1970-01-06' order by k", tables)._1 shouldBe
      List(Vector(Cell.Int32(1)))
    samePaths("select k from events where d != '1970-01-06' order by k", tables)._1 shouldBe
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
  }

  it should "combine with AND, OR, and NOT" in {
    samePaths(
      "select k from events where d > '1970-01-01' and k = 1 order by k",
      tables,
    )._1 shouldBe
      List(Vector(Cell.Int32(1)))
    samePaths(
      "select k from events where d > '1970-01-05' or k = 3 order by k",
      tables,
    )._1 shouldBe
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3)))
    samePaths("select k from events where not (d > '1970-01-01') order by k", tables)._1 shouldBe
      List(Vector(Cell.Int32(1)))
  }

  it should "read the date keyword" in {
    samePaths("select k from events where d > date '1970-01-02' order by k", tables)._1 shouldBe
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
  }

  "a timestamp literal beside a timestamp column" should "compare in microseconds" in {
    samePaths(
      "select k, ts from events where ts > '1970-01-01T00:00:01' order by k, ts",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(2), Cell.Timestamp(1_500_000L)))
    samePaths(
      "select k from events where ts = '1970-01-01T00:00:00.000002' order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(2)))
    samePaths(
      "select k from events where ts > timestamp '1970-01-01T00:00:01' order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(2)))
  }

  it should "read a date literal as midnight" in {
    samePaths(
      "select k, ts from events where ts > '1970-01-01' order by k, ts",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Timestamp(8L)),
        Vector(Cell.Int32(2), Cell.Timestamp(2L)),
        Vector(Cell.Int32(2), Cell.Timestamp(1_500_000L)),
      )
  }

  "a malformed literal" should "name its text" in {
    refused(
      "select k from events where d > 'not-a-date' order by k",
      "not-a-date is not a date",
      tables,
    )
    refused(
      "select k from events where d > '2020-13-01' order by k",
      "2020-13-01 is not a date",
      tables,
    )
    refused(
      "select k from events where ts > '1970-01-01T00:00:00.1234567' order by k",
      "1970-01-01T00:00:00.1234567 is not a date",
      tables,
    )
  }

  "a cross-kind literal" should "be refused" in {
    refused(
      "select k from events where d > '1970-01-01T00:00:00' order by k",
      "does not apply",
      tables,
    )
    refused("select k from events where d > 3 order by k", "Date is not supported", tables)
  }

  "BETWEEN on a temporal column" should "keep the inclusive span" in {
    samePaths(
      "select k from events where d between '1970-01-04' and '1970-01-06' order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
    samePaths(
      "select k from events where d not between '1970-01-04' and '1970-01-06' order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3)))
    samePaths(
      "select k from events where d between '1970-01-01' and null order by k",
      tables,
    )._1 shouldBe
      List.empty[Vector[Cell]]
    samePaths(
      "select k from events where ts between '1970-01-01T00:00:00' and '1970-01-01T00:00:00.000008' order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
  }

  "IN on a temporal column" should "keep the listed members" in {
    samePaths(
      "select k from events where d in ('1970-01-06', '1970-01-01') order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1)))
    samePaths(
      "select k from events where d in ('1970-01-06', null) order by k",
      tables,
    )._1 shouldBe
      List(Vector(Cell.Int32(1)))
    samePaths(
      "select k from events where ts in ('1970-01-01T00:00:00.000002', '1970-01-01T00:00:00.000008') order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
    samePaths(
      "select k from events where ts in (timestamp '1970-01-01T00:00:00.000002') order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(2)))
  }

  it should "refuse a string IN item that is not a date or timestamp" in {
    refused(
      "select k from events where d in ('nope') order by k",
      "nope is not a date",
      tables,
    )
    refused(
      "select k from events where ts in ('nope') order by k",
      "nope is not a timestamp",
      tables,
    )
  }

  it should "apply after a conjunct and read a subquery" in {
    samePaths(
      "select k from events where d in ('1970-01-06', '1970-01-08') and k = 3 order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(3)))
    samePaths(
      "select k from events where d in (select d2 from pairs) order by k",
      tables,
    )._1 shouldBe
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
    samePaths(
      "select k from events a where exists (select 1 from pairs b where b.d2 = a.d) order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
  }

  "ORDER BY on a temporal column" should "order days and microseconds, nulls last" in {
    samePaths("select k, d from events order by d", tables)._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Date(-2)),
        Vector(Cell.Int32(2), Cell.Date(4)),
        Vector(Cell.Int32(1), Cell.Date(5)),
        Vector(Cell.Int32(3), Cell.Date(7)),
        Vector(Cell.Int32(2), Cell.Null),
      )
    samePaths("select k, d from events order by d desc", tables)._1 shouldBe
      List(
        Vector(Cell.Int32(3), Cell.Date(7)),
        Vector(Cell.Int32(1), Cell.Date(5)),
        Vector(Cell.Int32(2), Cell.Date(4)),
        Vector(Cell.Int32(1), Cell.Date(-2)),
        Vector(Cell.Int32(2), Cell.Null),
      )
    samePaths("select k, ts from events order by ts", tables)._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Timestamp(-4L)),
        Vector(Cell.Int32(2), Cell.Timestamp(2L)),
        Vector(Cell.Int32(1), Cell.Timestamp(8L)),
        Vector(Cell.Int32(2), Cell.Timestamp(1_500_000L)),
        Vector(Cell.Int32(3), Cell.Null),
      )
  }

  "GROUP BY on a temporal column" should "group days and microseconds, a null key forming its own group" in {
    samePaths("select d, count(*) as c from events group by d order by d", tables)._1 shouldBe
      List(
        Vector(Cell.Date(-2), Cell.Int64(1)),
        Vector(Cell.Date(4), Cell.Int64(1)),
        Vector(Cell.Date(5), Cell.Int64(1)),
        Vector(Cell.Date(7), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      )
    samePaths("select ts, count(*) as c from events group by ts order by ts", tables)._1 shouldBe
      List(
        Vector(Cell.Timestamp(-4L), Cell.Int64(1)),
        Vector(Cell.Timestamp(2L), Cell.Int64(1)),
        Vector(Cell.Timestamp(8L), Cell.Int64(1)),
        Vector(Cell.Timestamp(1_500_000L), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      )
    samePaths("select d, count(d) as c from events group by d order by d", tables)._1 shouldBe
      List(
        Vector(Cell.Date(-2), Cell.Int64(1)),
        Vector(Cell.Date(4), Cell.Int64(1)),
        Vector(Cell.Date(5), Cell.Int64(1)),
        Vector(Cell.Date(7), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(0)),
      )
  }

  it should "min, max, and count distinct within a group" in {
    samePaths(
      "select k, min(ts) as mn, max(ts) as mx from events group by k order by k",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Timestamp(-4L), Cell.Timestamp(8L)),
        Vector(Cell.Int32(2), Cell.Timestamp(2L), Cell.Timestamp(1_500_000L)),
        Vector(Cell.Int32(3), Cell.Null, Cell.Null),
      )
    samePaths(
      "select k, min(d) as mn, max(d) as mx from events group by k order by k",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Date(-2), Cell.Date(5)),
        Vector(Cell.Int32(2), Cell.Date(4), Cell.Date(4)),
        Vector(Cell.Int32(3), Cell.Date(7), Cell.Date(7)),
      )
    samePaths(
      "select k, count(distinct d) as c from events group by k order by k",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Int64(2)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
      )
    samePaths(
      "select k, count(distinct ts) as c from events group by k order by k",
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
      "select d, count(*) as c from events group by d having count(*) >= 1 order by d",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Date(-2), Cell.Int64(1)),
        Vector(Cell.Date(4), Cell.Int64(1)),
        Vector(Cell.Date(5), Cell.Int64(1)),
        Vector(Cell.Date(7), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      )
  }

  it should "filter a date or timestamp key with HAVING" in {
    samePaths(
      "select d, count(*) as c from events group by d having d > '1970-01-07' order by d",
      tables,
    )._1 shouldBe List(Vector(Cell.Date(7), Cell.Int64(1)))
    samePaths(
      "select ts, count(*) as c from events group by ts having ts > '1970-01-01T00:00:01' order by ts",
      tables,
    )._1 shouldBe List(Vector(Cell.Timestamp(1_500_000L), Cell.Int64(1)))
  }

  "a scalar aggregate" should "count distinct and present temporal values" in {
    scalarValue("select count(distinct d) as c from events", tables) shouldBe 4L
    scalarValue("select count(distinct ts) as c from events", tables) shouldBe 4L
    scalarValue("select count(d) as c from events", tables) shouldBe 4L
  }

  it should "agree on a temporal min or max and refuse a temporal sum" in {
    samePaths("select min(d) as mn from events", tables)._1 shouldBe List(Vector(Cell.Date(-2)))
    samePaths("select max(ts) as mx from events", tables)._1 shouldBe
      List(Vector(Cell.Timestamp(1_500_000L)))
    refused("select sum(d) as s from events", "sum of Date is not supported", tables)
  }

  "a join on a temporal key" should "match days and microseconds" in {
    samePaths(
      "select a.k as kk, b.d2 as dd from events a join pairs b on a.d = b.d2 order by kk, dd",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Date(5)),
        Vector(Cell.Int32(2), Cell.Date(4)),
        Vector(Cell.Int32(3), Cell.Date(7)),
      )
    samePaths(
      "select a.k as kk, b.ts2 as tt from events a join pairs b on a.ts = b.ts2 order by kk, tt",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Timestamp(8L)),
        Vector(Cell.Int32(2), Cell.Timestamp(2L)),
        Vector(Cell.Int32(2), Cell.Timestamp(1_500_000L)),
      )
  }

  "a temporal CAST" should "parse strings into days and microseconds" in {
    samePaths("select k, cast(s as date) as d from castTable order by k", tables)._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Date(1)),
        Vector(Cell.Int32(2), Cell.Date(-2)),
        Vector(Cell.Int32(3), Cell.Date(18263)),
        Vector(Cell.Int32(4), Cell.Null),
      )
    samePaths("select k, cast(s as timestamp) as ts from castTable order by k", tables)._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Timestamp(86_400_000_000L)),
        Vector(Cell.Int32(2), Cell.Timestamp(-172_800_000_000L)),
        Vector(Cell.Int32(3), Cell.Timestamp(1_577_923_200_000_000L)),
        Vector(Cell.Int32(4), Cell.Null),
      )
    samePaths("select k, cast(t as timestamp) as ts from castTable order by k", tables)._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Timestamp(104_767_000_000L)),
        Vector(Cell.Int32(2), Cell.Timestamp(-500_000L)),
        Vector(Cell.Int32(3), Cell.Timestamp(1_591_517_350_000_000L)),
        Vector(Cell.Int32(4), Cell.Null),
      )
  }

  it should "format dates and timestamps as text" in {
    samePaths("select d, cast(d as varchar) as txt from events order by d", tables)._1 shouldBe
      List(
        Vector(Cell.Date(-2), Cell.Utf8("1969-12-30")),
        Vector(Cell.Date(4), Cell.Utf8("1970-01-05")),
        Vector(Cell.Date(5), Cell.Utf8("1970-01-06")),
        Vector(Cell.Date(7), Cell.Utf8("1970-01-08")),
        Vector(Cell.Null, Cell.Null),
      )
    samePaths("select ts, cast(ts as varchar) as txt from events order by ts", tables)._1 shouldBe
      List(
        Vector(Cell.Timestamp(-4L), Cell.Utf8("1969-12-31 23:59:59.999996")),
        Vector(Cell.Timestamp(2L), Cell.Utf8("1970-01-01 00:00:00.000002")),
        Vector(Cell.Timestamp(8L), Cell.Utf8("1970-01-01 00:00:00.000008")),
        Vector(Cell.Timestamp(1_500_000L), Cell.Utf8("1970-01-01 00:00:01.5")),
        Vector(Cell.Null, Cell.Null),
      )
  }

  it should "move between the temporal kinds" in {
    samePaths("select d, cast(d as timestamp) as ts from events order by d", tables)._1 shouldBe
      List(
        Vector(Cell.Date(-2), Cell.Timestamp(-172_800_000_000L)),
        Vector(Cell.Date(4), Cell.Timestamp(345_600_000_000L)),
        Vector(Cell.Date(5), Cell.Timestamp(432_000_000_000L)),
        Vector(Cell.Date(7), Cell.Timestamp(604_800_000_000L)),
        Vector(Cell.Null, Cell.Null),
      )
    samePaths("select ts, cast(ts as date) as d from events order by ts", tables)._1 shouldBe
      List(
        Vector(Cell.Timestamp(-4L), Cell.Date(-1)),
        Vector(Cell.Timestamp(2L), Cell.Date(0)),
        Vector(Cell.Timestamp(8L), Cell.Date(0)),
        Vector(Cell.Timestamp(1_500_000L), Cell.Date(0)),
        Vector(Cell.Null, Cell.Null),
      )
    samePaths("select d, cast(d as date) as same from events order by d", tables)._1 shouldBe
      List(
        Vector(Cell.Date(-2), Cell.Date(-2)),
        Vector(Cell.Date(4), Cell.Date(4)),
        Vector(Cell.Date(5), Cell.Date(5)),
        Vector(Cell.Date(7), Cell.Date(7)),
        Vector(Cell.Null, Cell.Null),
      )
  }

  it should "refuse a number beside a temporal kind and a malformed string" in {
    refused(
      "select k, cast(k as date) as d from events order by k",
      "CAST is not supported",
      tables,
    )
    refused(
      "select k, cast(d as int) as d from events order by k",
      "CAST is not supported",
      tables,
    )
    refused(
      "select k, cast(k as timestamp) as ts from events order by k",
      "CAST is not supported",
      tables,
    )
    refused(
      "select k, cast('bad' as date) as d from legacy order by k",
      "bad is not a date",
      tables,
    )
    samePaths(
      "select k, cast('2020-01-02T05:06:07' as date) as d from legacy order by k",
      tables,
    )._1 shouldBe
      List(
        // A literal CAST to DATE folds through SqlDate, which yields the legacy Int32 day.
        Vector(Cell.Int32(1), Cell.Int32(18263)),
        Vector(Cell.Int32(2), Cell.Int32(18263)),
        Vector(Cell.Int32(3), Cell.Int32(18263)),
      )
    refusedAtCollect(
      "select k, cast(bad as date) as d from castTable order by k",
      "not-a-date is not a DATE",
      tables,
    )
  }

  "the int32 and int64 date convention" should "stay unchanged beside int columns" in {
    samePaths("select day from legacy where day = '1970-01-06' order by day", tables)._1 shouldBe
      List(Vector(Cell.Int32(5)))
    samePaths("select sec from legacy where sec = '1970-01-06' order by sec", tables)._1 shouldBe
      List(Vector(Cell.Int64(432000L)))
    samePaths(
      "select k, cast('2020-01-02' as date) as day from legacy order by k",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Int32(18263)),
        Vector(Cell.Int32(2), Cell.Int32(18263)),
        Vector(Cell.Int32(3), Cell.Int32(18263)),
      )
    samePaths(
      "select k, '1970-01-01T00:00:00.000005' as x from legacy order by k",
      tables,
    )._1 shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Timestamp(5L)),
        Vector(Cell.Int32(2), Cell.Timestamp(5L)),
        Vector(Cell.Int32(3), Cell.Timestamp(5L)),
      )
  }

  "a scalar subquery" should "compare a temporal column with a temporal cell" in {
    samePaths(
      "select k from events where d = (select d2 from pairs where k2 = 1) order by k",
      tables,
    )._1 shouldBe List(Vector(Cell.Int32(1)))
  }

  private def scalarValue(
      sql: String,
      input: Map[String, Dataset[Row]],
  ): Long =
    Sql.run(sql, input) match
      case QueryResult.Value(Some(value), _) => value
      case QueryResult.Value(None, _) => fail("expected a scalar")
      case QueryResult.Rows(_) => fail("expected a scalar")
