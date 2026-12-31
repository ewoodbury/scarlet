package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, EngineConfig, WideInput}
import com.ewoodbury.scarlet.execution.SuiteFixtures.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}
import com.ewoodbury.scarlet.support.Check

/** Three checksummed statements, plus a group, a boolean filter, and a named refusal. */
class TestSqlConvert extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "count" should "match query 0" in {
    val (result, shape) = value("select count(*) from hits", Map("hits" -> ClickBenchSlice.scan()))
    result shouldBe ClickBenchSlice.countAll
    shape shouldBe "Scan"
  }

  "a filter" should "match query 1" in {
    val (result, shape) = value(
      "select count(*) from hits where AdvEngineID <> 0",
      Map("hits" -> ClickBenchSlice.scan()),
    )
    result shouldBe ClickBenchSlice.countAdv
    shape shouldBe "WideFilter0(Scan)"
  }

  "a long equality" should "match query 19" in {
    val (result, shape) = value(
      "select sum(UserID) from hits where UserID = 7",
      Map("hits" -> ClickBenchSlice.scan()),
    )
    result shouldBe ClickBenchSlice.matchedId
    shape shouldBe "WideFilter2(Scan)"
  }

  "an added literal" should "match query 29" in {
    val (result, shape) = value(
      "select sum(ResolutionWidth + 11) from hits",
      Map("hits" -> ClickBenchSlice.scan()),
    )
    result shouldBe ClickBenchSlice.sumWidthPlus
    shape shouldBe "WideCompute(Scan)"
  }

  "a product" should "match query 6" in {
    val (result, shape) = value(
      """select sum(price * discount) from lineitem
        |where ship >= 100 and ship < 200 and discount >= 5 and discount <= 7
        |and quantity < 24""".stripMargin,
      Map("lineitem" -> lineitem()),
    )
    result shouldBe TpchSlice.revenue
    shape shouldBe "WideCompute(WideFilter2(WideFilter1(WideFilter1(WideFilter0(WideFilter0(Scan))))))"
  }

  "an empty phrase" should "match query 10" in {
    val (result, shape) = value(
      "select count(*) from hits where SearchPhrase <> ''",
      Map("hits" -> phraseHits()),
    )
    result shouldBe ClickBenchSlice.notEmpty
    shape shouldBe "WideFilter3(Scan)"
  }

  "a count by key" should "drop the other aggregates" in {
    val (result, shape) = grouped(
      """select AdvEngineID, count(*) from hits
        |where AdvEngineID <> 0 group by AdvEngineID""".stripMargin,
      Map("hits" -> ClickBenchSlice.scan()),
      countOnly,
    )
    result shouldBe ClickBenchSlice.countAdv
    shape shouldBe "WideGroupList(WideFilter0(Scan))"
  }

  "a join" should "match the hand plan" in {
    val orders = DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array(1, 2, 3))), 2)
    val lines = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("rid", Array(2, 3, 3)),
        WideInput.ints("amount", Array(10, 20, 30)),
      ),
      2,
    )
    val hand = orders.joinColumns(lines, 0, 0)
    val handCount = hand.count()
    val handShape = PhysicalPlanner.lower(hand.plan).map(_.shape).getOrElse("none")
    val (result, shape) = value(
      "select count(*) from orders join lines on orders.id = lines.rid",
      Map("orders" -> orders, "lines" -> lines),
    )
    result shouldBe handCount
    shape shouldBe handShape
  }

  "a join chain" should "keep the written order" in {
    val customer = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("custkey", Array(1, 2)),
        WideInput.strings("segment", Array("BUILDING", "AUTO")),
      ),
      1,
    )
    val orders = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("orderkey", Array(10, 11, 12)),
        WideInput.ints("custkey", Array(1, 1, 2)),
      ),
      1,
    )
    val lines = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("orderkey", Array(10, 11, 11, 12)),
        WideInput.ints("qty", Array(1, 2, 3, 4)),
      ),
      1,
    )
    val hand = customer.joinColumns(orders, 0, 1).joinColumns(lines, 2, 0)
    val handCount = hand.count()
    val handShape = PhysicalPlanner.lower(hand.plan).map(_.shape).getOrElse("none")
    val tables = Map("customer" -> customer, "orders" -> orders, "lines" -> lines)
    val (result, shape) = value(
      """select count(*) from customer
        |join orders on customer.custkey = orders.custkey
        |join lines on orders.orderkey = lines.orderkey""".stripMargin,
      tables,
    )
    result shouldBe handCount
    result shouldBe 4L
    shape shouldBe handShape
  }

  "a repeated join" should "name the table" in {
    refused(
      "select count(*) from tiny join tiny on id = id",
      "already joined",
      Map("tiny" -> tiny()),
    )
  }

  "a sorted group" should "match query 15" in {
    val (result, shape) = grouped(
      """select UserID, count(*), sum(UserID), min(UserID), max(UserID)
        |from hits group by UserID
        |order by UserID desc
        |limit 10""".stripMargin,
      Map("hits" -> ClickBenchSlice.scan()),
      ClickBenchSlice.topUserChecksum,
    )
    result shouldBe ClickBenchSlice.topUserMix
    shape shouldBe "WideLimit(WideSort(WideGroup(Scan)))"
  }

  "count order" should "resolve count star" in {
    val sql =
      """select UserID, count(*) from hits group by UserID
        |order by count(*) desc limit 10""".stripMargin
    val (columnar, columnarShape) = listed(sql, columnar = true)
    val (rows, _) = listed(sql, columnar = false)
    columnar.length shouldBe 10
    rows.length shouldBe 10
    columnarShape shouldBe "WideLimit(WideSort(WideGroupList(Scan)))"
    countsOf(columnar) shouldBe List.fill(10)(1L)
    countsOf(rows) shouldBe List.fill(10)(1L)
  }

  "a descending limit" should "keep the largest ids" in {
    val (cells, shape) = listed(
      "select id from tiny order by id desc limit 2",
      columnar = true,
      Map("tiny" -> tiny()),
    )
    val (rows, _) = listed(
      "select id from tiny order by id desc limit 2",
      columnar = false,
      Map("tiny" -> tiny()),
    )
    cells shouldBe rows
    cells.map(_.cells) shouldBe List(Vector(Cell.Int32(4)), Vector(Cell.Int32(3)))
    shape shouldBe "WideLimit(WideSort(Scan))"
  }

  "a url group" should "match query 33" in {
    val (result, shape) = grouped(
      """select URL, count(*), sum(AdvEngineID), min(AdvEngineID), max(AdvEngineID)
        |from hits group by URL""".stripMargin,
      Map("hits" -> ClickBenchSlice.urls()),
      ClickBenchSlice.phraseChecksum,
    )
    result shouldBe ClickBenchSlice.urlMix
    shape shouldBe "WideGroup(Scan)"
  }

  "a string group" should "match query 12" in {
    val (result, shape) = grouped(
      """select SearchPhrase, count(*), sum(AdvEngineID), min(AdvEngineID), max(AdvEngineID)
        |from hits group by SearchPhrase""".stripMargin,
      Map("hits" -> ClickBenchSlice.phrases()),
      ClickBenchSlice.phraseChecksum,
    )
    result shouldBe ClickBenchSlice.phraseMix
    shape shouldBe "WideGroup(Scan)"
  }

  "a minute" should "match query 18" in {
    val sql =
      """select extract(minute from EventTime), count(*)
        |from hits group by extract(minute from EventTime)""".stripMargin
    val tables = Map("hits" -> ClickBenchSlice.events())
    val (columnar, shape) = listed(sql, columnar = true, tables)
    val (rows, _) = listed(sql, columnar = false, tables)
    shape shouldBe "WideGroupList(WideCompute(Scan))"
    columnar.length shouldBe 60
    rows.length shouldBe 60
    countFor(columnar, 0) shouldBe 120L
    countFor(rows, 0) shouldBe 120L
    countFor(columnar, 8) shouldBe 76L
    countFor(rows, 8) shouldBe 76L
    countOnly(columnar) shouldBe ClickBenchSlice.countAll
    countOnly(rows) shouldBe ClickBenchSlice.countAll
  }

  "a truncated minute" should "match query 42" in {
    val sql =
      """select date_trunc('minute', EventTime), count(*)
        |from hits group by date_trunc('minute', EventTime)""".stripMargin
    val tables = Map("hits" -> ClickBenchSlice.events())
    val (columnar, shape) = listed(sql, columnar = true, tables)
    val (rows, _) = listed(sql, columnar = false, tables)
    shape shouldBe "WideGroupList(WideCompute(Scan))"
    columnar.length shouldBe 69
    rows.length shouldBe 69
    countForLong(columnar, 0L) shouldBe 60L
    countForLong(rows, 0L) shouldBe 60L
    countForLong(columnar, 4080L) shouldBe 16L
    countForLong(rows, 4080L) shouldBe 16L
    countOnly(columnar) shouldBe ClickBenchSlice.countAll
    countOnly(rows) shouldBe ClickBenchSlice.countAll
  }

  "a negative epoch" should "floor to the previous minute" in {
    val table = DatasetPlans.ofColumns(
      Vector(WideInput.longs("EventTime", Array(-1L, 0L, 61L))),
      1,
    )
    val tables = Map("hits" -> table)
    val (minutes, minuteShape) = listed(
      "select extract(minute from EventTime) from hits",
      columnar = true,
      tables,
    )
    val (minuteRows, _) = listed(
      "select extract(minute from EventTime) from hits",
      columnar = false,
      tables,
    )
    minuteShape shouldBe "WideCompute(Scan)"
    minutes.map(_.cells) shouldBe minuteRows.map(_.cells)
    minutes.map(_.cells) shouldBe List(
      Vector(Cell.Int32(59)),
      Vector(Cell.Int32(0)),
      Vector(Cell.Int32(1)),
    )
    val (truncated, truncShape) = listed(
      "select date_trunc('minute', EventTime) from hits",
      columnar = true,
      tables,
    )
    val (truncRows, _) = listed(
      "select date_trunc('minute', EventTime) from hits",
      columnar = false,
      tables,
    )
    truncShape shouldBe "WideCompute(Scan)"
    truncated.map(_.cells) shouldBe truncRows.map(_.cells)
    truncated.map(_.cells) shouldBe List(
      Vector(Cell.Int64(-60L)),
      Vector(Cell.Int64(0L)),
      Vector(Cell.Int64(60L)),
    )
  }

  "a decade extract" should "name the node" in {
    named("select extract(decade from id) from tiny", "EXTRACT")
  }

  "a day truncation" should "name the node" in {
    named("select date_trunc('day', id) from tiny", "a string")
  }

  "a minute of an int" should "stay out" in {
    named("select extract(minute from id) from tiny", "minute of Int32 is not supported")
  }

  "a date literal" should "compare an int64 epoch to midnight" in {
    val midnight = dayOf("2013-07-01").toLong * 86400L
    val table = DatasetPlans.ofColumns(
      Vector(WideInput.longs("EventTime", Array(midnight - 1L, midnight, midnight + 1L))),
      1,
    )
    val sql = "select count(*) from hits where EventTime >= '2013-07-01'"
    val (result, shape) = value(sql, Map("hits" -> table))
    result shouldBe 2L
    shape shouldBe "WideFilter0(Scan)"
    val (stamped, stampedShape) = value(
      "select count(*) from hits where EventTime >= timestamp '2013-07-01 00:00:00'",
      Map("hits" -> table),
    )
    stamped shouldBe 2L
    stampedShape shouldBe shape
  }

  "a date literal" should "compare an int32 column to the day count" in {
    val start = dayOf("2013-07-01")
    val end = dayOf("2013-07-31")
    val table = DatasetPlans.ofColumns(
      Vector(WideInput.ints("EventDate", Array(start - 1, start, end, end + 1))),
      1,
    )
    val (result, shape) = value(
      "select count(*) from hits where EventDate >= '2013-07-01' and EventDate <= '2013-07-31'",
      Map("hits" -> table),
    )
    result shouldBe 2L
    shape shouldBe "WideFilter0(WideFilter0(Scan))"
  }

  "a malformed date" should "name the text" in {
    refused(
      "select count(*) from hits where EventTime >= '2013-07-32'",
      "2013-07-32 is not a date",
      Map("hits" -> ClickBenchSlice.events()),
    )
  }

  "a plain string" should "name the node" in {
    named("select count(*) from tiny where id >= 'noon'", "does not apply")
  }

  "a date group key" should "compute one constant" in {
    val day = dayOf("2013-07-01")
    val tables = Map("tiny" -> tiny())
    val sql = "select '2013-07-01', count(*) from tiny group by '2013-07-01'"
    val (columnar, shape) = listed(sql, columnar = true, tables)
    val (rows, _) = listed(sql, columnar = false, tables)
    shape shouldBe "WideGroupList(WideCompute(Scan))"
    columnar.map(_.cells) shouldBe rows.map(_.cells)
    columnar.lift(0).map(_.cells) shouldBe Some(Vector(Cell.Int32(day), Cell.Int64(4L)))
  }

  "a folded month" should "group by one constant" in {
    val end = dayOf("1995-10-01")
    val tables = Map("tiny" -> tiny())
    val sql =
      """select date '1995-07-01' + interval '3' month, count(*)
        |from tiny group by date '1995-07-01' + interval '3' month""".stripMargin
    val (columnar, shape) = listed(sql, columnar = true, tables)
    val (rows, _) = listed(sql, columnar = false, tables)
    shape shouldBe "WideGroupList(WideCompute(Scan))"
    columnar.map(_.cells) shouldBe rows.map(_.cells)
    columnar.lift(0).map(_.cells) shouldBe Some(Vector(Cell.Int32(end), Cell.Int64(4L)))
  }

  "a malformed date group" should "name the text" in {
    refused(
      "select '2013-07-32', count(*) from tiny group by '2013-07-32'",
      "2013-07-32 is not a date",
      Map("tiny" -> tiny()),
    )
  }

  "an expression group" should "match query 35" in {
    val sql =
      """select ResolutionWidth - 1, count(*)
        |from hits group by ResolutionWidth - 1""".stripMargin
    val (columnar, shape) = listed(sql, columnar = true)
    val (rows, _) = listed(sql, columnar = false)
    shape shouldBe "WideGroupList(WideCompute(Scan))"
    columnar.length shouldBe 200
    rows.length shouldBe 200
    countFor(columnar, 799) shouldBe 21L
    countFor(rows, 799) shouldBe 21L
    countFor(columnar, 895) shouldBe 20L
    countFor(rows, 895) shouldBe 20L
    countOnly(columnar) shouldBe ClickBenchSlice.countAll
    countOnly(rows) shouldBe ClickBenchSlice.countAll
  }

  "a long expression group" should "keep one row per user" in {
    val sql = "select UserID - 1, count(*) from hits group by UserID - 1"
    val (columnar, shape) = listed(sql, columnar = true)
    val (rows, _) = listed(sql, columnar = false)
    shape shouldBe "WideGroupList(WideCompute(Scan))"
    columnar.length shouldBe 4096
    rows.length shouldBe 4096
    countOnly(columnar) shouldBe ClickBenchSlice.countAll
    countOnly(rows) shouldBe ClickBenchSlice.countAll
  }

  "a constant group" should "keep the literal" in {
    val sql = "select 1, count(*) from tiny group by 1"
    val tables = Map("tiny" -> tiny())
    val (columnar, shape) = listed(sql, columnar = true, tables)
    val (rows, _) = listed(sql, columnar = false, tables)
    shape shouldBe "WideGroupList(WideCompute(Scan))"
    columnar.map(_.cells) shouldBe rows.map(_.cells)
    columnar.lift(0).map(_.cells) shouldBe Some(Vector(Cell.Int32(1), Cell.Int64(4L)))
  }

  "a group by ordinal" should "drop the constant key from the grouping" in {
    val sql = "select 1, URL, count(*) as c from hits group by 1, URL"
    val tables = Map(
      "hits" -> DatasetPlans.ofColumns(
        Vector(WideInput.strings("URL", Array("b", "a", "a"))),
        1,
      ),
    )
    val (columnar, shape) = listed(sql, columnar = true, tables)
    val (rows, _) = listed(sql, columnar = false, tables)
    shape shouldBe "WideCompute(WideGroupList(WideCompute(Scan)))"
    columnar.map(_.cells) shouldBe rows.map(_.cells)
    // group output order is not a contract (WideGroup); the rows are
    columnar.map(_.cells).toSet shouldBe Set(
      Vector(Cell.Int32(1), Cell.Utf8("b"), Cell.Int64(1L)),
      Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Int64(2L)),
    )
  }

  "a group ordinal" should "stay inside the select list" in {
    val low = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select id, count(*) from tiny group by 0", Map("tiny" -> tiny()))
    }
    low.getMessage should include("group ordinal 0 is outside the select list")
    val high = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select id, count(*) from tiny group by 3", Map("tiny" -> tiny()))
    }
    high.getMessage should include("group ordinal 3 is outside the select list")
  }

  "three group keys" should "count each triple" in {
    val tables = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.strings("a", Array("x", "x", "y")),
          WideInput.ints("b", Array(1, 1, 2)),
          WideInput.longs("c", Array(7L, 7L, 8L)),
        ),
        1,
      ),
    )
    val sql = "select a, b, c, count(*) from t group by a, b, c"
    val (columnar, shape) = listed(sql, columnar = true, tables)
    val (rows, _) = listed(sql, columnar = false, tables)
    shape shouldBe "WideGroupList(Scan)"
    columnar.map(_.cells) shouldBe rows.map(_.cells)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Utf8("x"), Cell.Int32(1), Cell.Int64(7L), Cell.Int64(2L)),
      Vector(Cell.Utf8("y"), Cell.Int32(2), Cell.Int64(8L), Cell.Int64(1L)),
    )
  }

  "a string expression group" should "name the node" in {
    refused(
      "select SearchPhrase, count(*) from hits group by length(SearchPhrase)",
      "must be in the GROUP BY or inside an aggregate",
      Map("hits" -> ClickBenchSlice.phrases()),
    )
  }

  "a group" should "match query 7" in {
    val (result, shape) = grouped(
      """select AdvEngineID, count(*), sum(AdvEngineID), min(AdvEngineID), max(AdvEngineID)
        |from hits where AdvEngineID <> 0 group by AdvEngineID""".stripMargin,
      Map("hits" -> ClickBenchSlice.scan()),
      ClickBenchSlice.groupedChecksum,
    )
    result shouldBe ClickBenchSlice.groupedMix
    shape shouldBe "WideGroup(WideFilter0(Scan))"
  }

  "or" should "keep either match" in {
    val (result, _) = value(
      "select count(*) from tiny where id = 1 or id = 3",
      Map("tiny" -> tiny()),
    )
    result shouldBe 2L
  }

  "not" should "negate one comparison" in {
    val (result, shape) = value(
      "select count(*) from tiny where not id = 2",
      Map("tiny" -> tiny()),
    )
    result shouldBe 3L
    shape shouldBe "WideFilter0(Scan)"
  }

  "divide" should "divide toward zero" in {
    val (result, _) = value("select sum(id // 2) from tiny", Map("tiny" -> tiny()))
    result shouldBe 4L
  }

  "a literal on the left" should "compare the column" in {
    val (atLeast, shape) = value(
      "select count(*) from tiny where 2 <= id",
      Map("tiny" -> tiny()),
    )
    atLeast shouldBe 3L
    shape shouldBe "WideFilter0(Scan)"
    val (atMost, _) = value(
      "select count(*) from tiny where 2 >= id",
      Map("tiny" -> tiny()),
    )
    atMost shouldBe 2L
  }

  "a union of counts" should "keep one copy of the total" in {
    val sql = "select count(*) from tiny union select count(*) from tiny"
    val (cells, _) = listed(sql, columnar = true, Map("tiny" -> tiny()))
    val (rows, _) = listed(sql, columnar = false, Map("tiny" -> tiny()))
    cells shouldBe rows
    cells.map(_.cells) shouldBe List(Vector(Cell.Int64(4L)))
  }

  "distinct on" should "name the node" in {
    named("select distinct on (id) id from tiny", "DISTINCT")
  }

  "a scalar distinct" should "name the node" in {
    named("select distinct count(*) from tiny", "DISTINCT")
  }

  "an offset" should "skip the first row" in {
    val sql = "select id from tiny order by id offset 1"
    val (cells, _) = listed(sql, columnar = true, Map("tiny" -> tiny()))
    val (rows, _) = listed(sql, columnar = false, Map("tiny" -> tiny()))
    cells shouldBe rows
    cells.map(_.cells) shouldBe List(
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(4)),
    )
  }

  "a fetch" should "count the rows" in {
    val (cells, _) = listed(
      "select count(*) from tiny fetch first 1 row only",
      columnar = true,
      Map("tiny" -> tiny()),
    )
    val (rows, _) = listed(
      "select count(*) from tiny fetch first 1 row only",
      columnar = false,
      Map("tiny" -> tiny()),
    )
    cells.map(_.cells) shouldBe rows.map(_.cells)
    cells.map(_.cells) shouldBe List(Vector(Cell.Int64(4L)))
  }

  "a top" should "name the node" in {
    named("select top 1 count(*) from tiny", "TOP")
  }

  "a left join" should "keep an unmatched row" in {
    val customers = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("custkey", Array(1, 2)),
        WideInput.longs("balance", Array(0L, 20L)),
      ),
      1,
    )
    val orders = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("orderkey", Array(10)),
        WideInput.ints("custkey", Array(1)),
      ),
      1,
    )
    val hand = customers.leftJoinColumns(orders, 0, 1)
    val handCount = hand.count()
    val handShape = PhysicalPlanner.lower(hand.plan).map(_.shape).getOrElse("none")
    val tables = Map("customer" -> customers, "orders" -> orders)
    val (result, shape) = value(
      "select count(*) from customer left join orders on customer.custkey = orders.custkey",
      tables,
    )
    result shouldBe 2L
    result shouldBe handCount
    shape shouldBe handShape
    shape shouldBe "WideBroadcastLeftJoin(Scan,Scan)"
    val (outerCount, outerShape) = value(
      "select count(*) from customer left outer join orders on customer.custkey = orders.custkey",
      tables,
    )
    outerCount shouldBe 2L
    outerShape shouldBe shape
  }

  "a right join" should "match DuckDB" in {
    val tables = Map("tiny" -> tiny())
    val sql = "select count(*) from tiny a right join tiny b on a.id = b.id"
    val (result, _) = value(sql, tables)
    result shouldBe 4L
    DuckConformance.query(sql, tables) shouldBe List(Vector(Cell.Int64(4L)))
  }

  "a full join" should "match DuckDB" in {
    val tables = Map("tiny" -> tiny())
    val sql = "select count(*) from tiny a full join tiny b on a.id = b.id"
    val (result, _) = value(sql, tables)
    result shouldBe 4L
    DuckConformance.query(sql, tables) shouldBe List(Vector(Cell.Int64(4L)))
  }

  "an exists" should "keep an order that has a late line" in {
    val tables = Map("orders" -> TpchSlice.existsOrders(), "lineitem" -> TpchSlice.existsLines())
    val sql =
      """select count(*) from orders
        |where orderdate >= date '1995-07-01'
        |and orderdate < date '1995-07-01' + interval '3' month and exists (
        |select * from lineitem
        |where lineitem.orderkey = orders.orderkey and commit < receipt)""".stripMargin
    val (result, shape) = value(sql, tables)
    result shouldBe 2L
    shape shouldBe "WideHashJoin(WideFilter1(WideFilter1(Scan)),WideProject(WideGroupList(WideFilter3(WideCompute(Scan)))))"
  }

  "query 5" should "keep orders inside the published year" in {
    val (result, shape) = value(
      """select count(*) from orders
        |where orderdate >= date '1994-01-01'
        |and orderdate < date '1994-01-01' + interval '1' year""".stripMargin,
      Map("orders" -> TpchSlice.localOrderRows()),
    )
    result shouldBe 3L
    shape shouldBe "WideFilter2(WideFilter2(Scan))"
  }

  "a correlated min" should "keep the matching cost" in {
    val tables = Map("supply" -> TpchSlice.supply(), "offer" -> TpchSlice.offers())
    val sql =
      """select count(*) from supply where cost = (
        |select min(cost) from offer
        |where offer.part = supply.part and offer.cost >= 8)""".stripMargin
    val (result, shape) = value(sql, tables)
    result shouldBe TpchSlice.minCostRows
    shape shouldBe
      "WideCompute(WideFilter3(WideCompute(WideHashJoin(Scan,WideHashJoin(WideProject(WideGroupList(WideDistinct(WideProject(Scan)))),WideProject(WideGroupList(WideFilter1(Scan))))))))"
  }

  "a greater correlated min" should "keep a cost above the minimum" in {
    val tables = Map("supply" -> TpchSlice.supply(), "offer" -> TpchSlice.offers())
    val sql =
      """select count(*) from supply where cost > (
        |select min(cost) from offer where offer.part = supply.part)""".stripMargin
    val (result, _) = value(sql, tables)
    result shouldBe 3L
  }

  "a scalar subquery" should "keep the greatest total" in {
    val tables = Map("revenue" -> TpchSlice.maxRevenue())
    val sql =
      "select count(*) from revenue where total = (select max(total) from revenue)"
    val (result, shape) = value(sql, tables)
    result shouldBe 1L
    shape shouldBe "WideFilter1(Scan)"
  }

  "not exists" should "keep an order with no late line" in {
    val tables = Map("orders" -> TpchSlice.existsOrders(), "lineitem" -> TpchSlice.existsLines())
    val sql =
      """select count(*) from orders
        |where orderdate >= date '1995-07-01'
        |and orderdate < date '1995-07-01' + interval '3' month and not exists (
        |select * from lineitem
        |where lineitem.orderkey = orders.orderkey and commit < receipt)""".stripMargin
    val (result, _) = value(sql, tables)
    result shouldBe 1L
  }

  "a correlated max" should "keep each order key" in {
    val tables = Map("orders" -> TpchSlice.existsOrders(), "lineitem" -> TpchSlice.existsLines())
    val sql =
      """select count(*) from orders where orderkey = (
        |select max(orderkey) from lineitem where lineitem.orderkey = orders.orderkey
        |)""".stripMargin
    val (result, _) = value(sql, tables)
    result shouldBe 4L
  }

  "an outer column inside a scalar" should "name the pattern" in {
    val tables = Map("orders" -> TpchSlice.existsOrders(), "lineitem" -> TpchSlice.existsLines())
    refused(
      "select count(*) from orders where orderkey = (select max(orders.orderkey) from lineitem)",
      "correlated",
      tables,
    )
  }

  "a joined scalar" should "count the inner maximum" in {
    val tables = Map("orders" -> TpchSlice.existsOrders(), "lineitem" -> TpchSlice.existsLines())
    val sql =
      """select count(*) from orders where orderkey = (
        |select max(lineitem.orderkey) from lineitem
        |join orders on lineitem.orderkey = orders.orderkey)""".stripMargin
    val (result, _) = value(sql, tables)
    result shouldBe 1L
  }

  "an in subquery" should "keep each id" in {
    val (result, _) = value(
      "select count(*) from tiny where id in (select id from tiny)",
      Map("tiny" -> tiny()),
    )
    result shouldBe 4L
  }

  "an ordered string" should "sort one string column" in {
    val sql =
      "select SearchPhrase from hits where SearchPhrase <> '' order by SearchPhrase limit 1"
    val tables = Map("hits" -> phraseHits())
    val (columnar, columnarShape) = listed(sql, columnar = true, tables)
    val (rows, _) = listed(sql, columnar = false, tables)
    columnarShape shouldBe "WideProject(WideLimit(WideSort(WideFilter3(Scan))))"
    columnar.map(_.cells) shouldBe rows.map(_.cells)
    columnar.headOption.map(_.cells) shouldBe Some(Vector(Cell.Utf8("p0")))
  }

  "an ordered expression" should "keep the input order of the expression" in {
    val sql = "select id from tiny order by 5 - id"
    val (cells, _) = listed(sql, columnar = true, Map("tiny" -> tiny()))
    val (rows, _) = listed(sql, columnar = false, Map("tiny" -> tiny()))
    cells shouldBe rows
    cells.map(_.cells) shouldBe List(4, 3, 2, 1).map(id => Vector(Cell.Int32(id)))
  }

  "two sort keys" should "keep both columns ascending" in {
    val sql = "select id from tiny order by id, id"
    val (cells, shape) = listed(sql, columnar = true, Map("tiny" -> tiny()))
    val (rows, _) = listed(sql, columnar = false, Map("tiny" -> tiny()))
    cells shouldBe rows
    cells.map(_.cells) shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(4)),
    )
    shape shouldBe "WideSort(Scan)"
  }

  "a descending second key" should "keep the first key's order" in {
    val sql = "select id from tiny order by id, id desc"
    val (cells, shape) = listed(sql, columnar = true, Map("tiny" -> tiny()))
    val (rows, _) = listed(sql, columnar = false, Map("tiny" -> tiny()))
    cells shouldBe rows
    cells.map(_.cells) shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(4)),
    )
    shape shouldBe "WideSort(Scan)"
  }

  "a limit all" should "keep every row" in {
    val sql = "select id from tiny order by id limit all"
    val (cells, shape) = listed(sql, columnar = true, Map("tiny" -> tiny()))
    val (rows, _) = listed(sql, columnar = false, Map("tiny" -> tiny()))
    cells shouldBe rows
    cells.map(_.cells) shouldBe List(1, 2, 3, 4).map(id => Vector(Cell.Int32(id)))
    shape shouldBe "WideSort(Scan)"
  }

  "a limit offset" should "skip then keep" in {
    val sql = "select id from tiny order by id limit 1, 2"
    val (cells, shape) = listed(sql, columnar = true, Map("tiny" -> tiny()))
    val (rows, _) = listed(sql, columnar = false, Map("tiny" -> tiny()))
    cells shouldBe rows
    cells.map(_.cells) shouldBe List(Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
    shape shouldBe "WideLimit(1,WideSort(Scan))"
  }

  "an ordered value" should "name the node" in {
    named("select count(*) from tiny order by id", "ORDER BY")
  }

  "a limited value" should "count the rows" in {
    val (cells, _) =
      listed("select count(*) from tiny limit 1", columnar = true, Map("tiny" -> tiny()))
    val (rows, _) =
      listed("select count(*) from tiny limit 1", columnar = false, Map("tiny" -> tiny()))
    cells.map(_.cells) shouldBe rows.map(_.cells)
    cells.map(_.cells) shouldBe List(Vector(Cell.Int64(4L)))
  }

  "a string order" should "count the rows below the literal" in {
    val tables = Map("hits" -> phraseHits())
    val (below, shape) = value("select count(*) from hits where SearchPhrase < 'a'", tables)
    below shouldBe 820L
    shape shouldBe "WideFilter3(Scan)"
    val (kept, _) = value("select count(*) from hits where not SearchPhrase < 'a'", tables)
    kept shouldBe 2457L
  }

  "not like" should "drop a null and a match" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableStrings(
          "URL",
          Array("agoogle", "Google", "", "%xa", "x"),
          Array(true, true, true, true, false),
        ),
      ),
      2,
    )
    val tables = Map("hits" -> table)
    val (kept, shape) = value("select count(*) from hits where URL not like '%google%'", tables)
    kept shouldBe 3L
    shape shouldBe "WideFilter0(Scan)"
    val (matched, _) = value("select count(*) from hits where URL like '%a'", tables)
    matched shouldBe 1L
  }

  "like" should "match query 20" in {
    val (result, shape) = value(
      "select count(*) from hits where URL like '%google%'",
      Map("hits" -> ClickBenchSlice.urls()),
    )
    result shouldBe ClickBenchSlice.likeUrlsCount
    shape shouldBe "WideFilter3(Scan)"
  }

  "length" should "match query 27" in {
    val (result, shape) = value(
      "select sum(length(URL)) from hits",
      Map("hits" -> ClickBenchSlice.urls()),
    )
    result shouldBe ClickBenchSlice.urlLengthSum
    shape shouldBe "WideCompute(Scan)"
  }

  "a string min" should "match query 21" in {
    val (rows, shape) = listed(
      """select SearchPhrase, count(*), min(URL)
        |from hits where URL like '%google%' and SearchPhrase <> ''
        |group by SearchPhrase""".stripMargin,
      columnar = true,
      Map("hits" -> ClickBenchSlice.phrasesAndUrls()),
    )
    shape shouldBe "WideGroupList(WideFilter3(WideFilter4(Scan)))"
    val (_, rowShape) = listed(
      """select SearchPhrase, count(*), min(URL)
        |from hits where URL like '%google%' and SearchPhrase <> ''
        |group by SearchPhrase""".stripMargin,
      columnar = false,
      Map("hits" -> ClickBenchSlice.phrasesAndUrls()),
    )
    rowShape shouldBe "none"
    val found = rows.collectFirst {
      case row if row.cells.headOption.contains(Cell.Utf8("p0")) => row.cells
    }
    found shouldBe Some(Vector(Cell.Utf8("p0"), Cell.Int64(578L), Cell.Utf8("agoogle")))
  }

  "the host replace" should "keep the host" in {
    val hits = DatasetPlans.ofColumns(
      Vector(
        WideInput.strings(
          "Referer",
          Array("https://www.example.com/a", "bare"),
        ),
      ),
      1,
    )
    val (rows, shape) = listed(
      """select regexp_replace(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '\1') from hits""",
      columnar = true,
      Map("hits" -> hits),
    )
    shape shouldBe "WideCompute(Scan)"
    rows.map(row => row.cells.lift(0)) shouldBe List(
      Some(Cell.Utf8("example.com")),
      Some(Cell.Utf8("bare")),
    )
  }

  "a regex replace" should "name the node" in {
    refused(
      "select regexp_replace(SearchPhrase, 'a', 'b') from hits",
      "regexp_replace is not supported",
      Map("hits" -> phraseHits()),
    )
  }

  "count distinct" should "match query 4" in {
    val (result, shape) = value(
      "select count(distinct UserID) from hits",
      Map("hits" -> ClickBenchSlice.scan()),
    )
    result shouldBe ClickBenchSlice.distinctUsers
    shape shouldBe "Scan"
  }

  "a distinct phrase" should "match query 5" in {
    val (result, shape) = value(
      "select count(distinct SearchPhrase) from hits",
      Map("hits" -> ClickBenchSlice.phrases()),
    )
    result shouldBe ClickBenchSlice.distinctPhrases
    shape shouldBe "Scan"
  }

  "a distinct group" should "match query 8" in {
    val sql = "select AdvEngineID, count(distinct ResolutionWidth) from hits group by AdvEngineID"
    val (columnar, shape) = listed(sql, columnar = true)
    val (rows, _) = listed(sql, columnar = false)
    shape shouldBe "WideProject(WideProject(WideGroupList(WideGroupList(Scan))))"
    columnar.length shouldBe 8
    rows.length shouldBe 8
    distinctOf(columnar, 0) shouldBe ClickBenchSlice.distinctWidths
    distinctOf(rows, 0) shouldBe ClickBenchSlice.distinctWidths
  }

  "count and distinct" should "keep both columns" in {
    val sql =
      """select AdvEngineID, count(*), count(distinct ResolutionWidth)
        |from hits group by AdvEngineID""".stripMargin
    val (columnar, shape) = listed(sql, columnar = true)
    val (rows, _) = listed(sql, columnar = false)
    shape shouldBe "WideProject(WideGroupList(WideGroupList(Scan)))"
    countAndDistinct(columnar, 0) shouldBe ((512L, ClickBenchSlice.distinctWidths))
    countAndDistinct(rows, 0) shouldBe ((512L, ClickBenchSlice.distinctWidths))
  }

  "a string key" should "count distinct values of its measure" in {
    val sql =
      """select SearchPhrase, sum(AdvEngineID), count(distinct AdvEngineID)
        |from hits group by SearchPhrase""".stripMargin
    val (columnar, shape) = listed(sql, columnar = true, Map("hits" -> ClickBenchSlice.phrases()))
    val (rows, _) = listed(sql, columnar = false, Map("hits" -> ClickBenchSlice.phrases()))
    shape shouldBe "WideProject(WideProject(WideGroupList(WideGroupList(Scan))))"
    phraseDistinct(columnar, "p0") shouldBe ((2048L, 2L))
    phraseDistinct(rows, "p0") shouldBe ((2048L, 2L))
  }

  "distinct of an expression" should "count the unique results" in {
    val (result, _) = value("select count(distinct id + 1) from tiny", Map("tiny" -> tiny()))
    result shouldBe 4L
  }

  "sum distinct" should "name the node" in {
    named("select sum(distinct id) from tiny", "sum(distinct)")
  }

  "count distinct star" should "name the node" in {
    named("select count(distinct *) from tiny", "that function")
  }

  "two distinct counts" should "be refused" in {
    refused(
      """select AdvEngineID, count(distinct ResolutionWidth), count(distinct UserID)
          |from hits group by AdvEngineID""".stripMargin,
      "a group has one distinct count",
      Map("hits" -> ClickBenchSlice.scan()),
    )
  }

  "a float distinct" should "name the kind" in {
    val table = DatasetPlans.ofColumns(Vector(WideInput.doubles("w", Array(1.0, 2.0))), 2)
    refused(
      "select count(distinct w) from t",
      "distinct of Float64 is not supported",
      Map("t" -> table),
    )
  }

  "a bool distinct" should "name the kind" in {
    val table = DatasetPlans.ofColumns(Vector(WideInput.bools("b", Array(true, false))), 2)
    refused(
      "select count(distinct b) from t",
      "distinct of Bool is not supported",
      Map("t" -> table),
    )
  }

  "a decimal distinct" should "count each present value" in {
    val table = DatasetPlans.ofColumns(
      Vector(WideInput.decimals("d", 4, 0, Array(1L, 2L))),
      2,
    )
    Sql.run("select count(distinct d) from t", Map("t" -> table)) match
      case QueryResult.Rows(rows) =>
        rows.collect().map(_.cells) shouldBe List(Vector(Cell.Int64(2L)))
      case QueryResult.Value(Some(_), _) => fail("expected rows")
      case QueryResult.Value(None, _) => fail("expected a scalar value")
  }

  "between a literal and a column" should "keep the rows the bounds include" in {
    val sql = "select id from tiny where 2 between id and 3 order by id"
    val (cells, _) = listed(sql, columnar = true, Map("tiny" -> tiny()))
    val (rows, _) = listed(sql, columnar = false, Map("tiny" -> tiny()))
    cells shouldBe rows
    cells.map(_.cells) shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
  }

  private def value(sql: String, tables: Map[String, Dataset[Row]]): (Long, String) =
    val columnar = once(sql, tables, columnar = true)
    val rows = once(sql, tables, columnar = false)
    columnar._1 shouldBe rows._1
    columnar

  private def once(
      sql: String,
      tables: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): (Long, String) =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Value(Some(result), rows) =>
        val plan = rows.plan
        val shape = PhysicalPlanner.lower(plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        (result, shape)
      case QueryResult.Value(None, _) => fail(s"expected a value: $sql")
      case QueryResult.Rows(_) => fail(s"expected a value: $sql")

  private def grouped(
      sql: String,
      tables: Map[String, Dataset[Row]],
      mix: Iterable[Row] => Long,
  ): (Long, String) =
    def read(columnar: Boolean): (Long, String) =
      EngineConfig.set(base.copy(columnarExecution = columnar))
      Sql.run(sql, tables) match
        case QueryResult.Rows(rows) =>
          val shape = PhysicalPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
          if columnar then shape should not be "none"
          (mix(rows.collect()), shape)
        case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")
        case QueryResult.Value(None, _) => fail("expected a scalar value")
    val columnar = read(true)
    val rows = read(false)
    columnar._1 shouldBe rows._1
    columnar

  private def listed(
      sql: String,
      columnar: Boolean,
      tables: Map[String, Dataset[Row]] = Map("hits" -> ClickBenchSlice.scan()),
  ): (List[Row], String) =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) =>
        val shape = PhysicalPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        (rows.collect().toList, shape)
      case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def distinctOf(rows: List[Row], key: Int): Long =
    rows
      .collectFirst {
        case row if row.cells.headOption.contains(Cell.Int32(key)) =>
          row.cells.lift(1) match
            case Some(Cell.Int64(distinct)) => distinct
            case _ => fail(s"missing distinct for $key")
      }
      .getOrElse(fail(s"missing group $key"))

  private def countAndDistinct(rows: List[Row], key: Int): (Long, Long) =
    rows
      .collectFirst {
        case row if row.cells.headOption.contains(Cell.Int32(key)) =>
          (row.cells.lift(1), row.cells.lift(2)) match
            case (Some(Cell.Int64(count)), Some(Cell.Int64(distinct))) => (count, distinct)
            case _ => fail(s"missing count and distinct for $key")
      }
      .getOrElse(fail(s"missing group $key"))

  private def phraseDistinct(rows: List[Row], key: String): (Long, Long) =
    rows
      .collectFirst {
        case row if row.cells.headOption.contains(Cell.Utf8(key)) =>
          (row.cells.lift(1), row.cells.lift(2)) match
            case (Some(Cell.Int64(sum)), Some(Cell.Int64(distinct))) => (sum, distinct)
            case _ => fail(s"missing sum and distinct for $key")
      }
      .getOrElse(fail(s"missing group $key"))

  private def countsOf(rows: List[Row]): List[Long] =
    rows.map { row =>
      row.cells.lift(1) match
        case Some(Cell.Int64(count)) => count
        case _ => fail("a grouped count is the second cell")
    }

  private def named(sql: String, node: String): Unit =
    refused(sql, node, Map("tiny" -> tiny()))

  private def countForLong(rows: List[Row], key: Long): Long =
    rows
      .collectFirst {
        case row if row.cells.headOption.contains(Cell.Int64(key)) =>
          row.cells.lift(1) match
            case Some(Cell.Int64(count)) => count
            case _ => fail(s"missing count for $key")
      }
      .getOrElse(fail(s"missing group $key"))

  private def countFor(rows: List[Row], key: Int): Long =
    rows
      .collectFirst {
        case row if row.cells.headOption.contains(Cell.Int32(key)) =>
          row.cells.lift(1) match
            case Some(Cell.Int64(count)) => count
            case _ => fail(s"missing count for $key")
      }
      .getOrElse(fail(s"missing group $key"))

  private def countOnly(rows: Iterable[Row]): Long =
    rows.foldLeft(0L) { (total, row) =>
      row.cells.lift(1) match
        case Some(Cell.Int64(count)) => total + count
        case _ => fail("a grouped count is the second cell")
    }

  private def phraseHits(): Dataset[Row] =
    val rows = ClickBenchSlice.rowCount
    val phrase = WideInput.nullableStrings(
      "SearchPhrase",
      Array.tabulate(rows) { index =>
        if Check.same(index % 5, 0) then "" else "p" + (index % 7).toString
      },
      Array.tabulate(rows)(index => !Check.same(index % 5, 1)),
    )
    DatasetPlans.ofColumns(
      ClickBenchSlice.scanInputs() :+ phrase,
      ClickBenchSlice.partitions,
    )

  private def lineitem(): Dataset[Row] =
    val rows = TpchSlice.lineitemRows
    DatasetPlans.ofColumns(
      Vector(
        WideInput.longs("ship", Array.tabulate(rows)(index => 50L + (index % 200).toLong)),
        WideInput.longs("discount", Array.tabulate(rows)(index => (index % 11).toLong)),
        WideInput.longs("quantity", Array.tabulate(rows)(index => (index % 40).toLong)),
        WideInput.longs("price", Array.tabulate(rows)(index => ((index * 17) % 1000).toLong)),
      ),
      TpchSlice.partitions,
    )

  private def dayOf(text: String): Int =
    DateRule.parseDay(text) match
      case Some(day) => day
      case None => fail(s"$text is not a date")
