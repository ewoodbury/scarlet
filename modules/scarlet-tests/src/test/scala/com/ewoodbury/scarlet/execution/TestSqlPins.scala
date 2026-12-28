package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, EngineConfig, WideInput}
import com.ewoodbury.scarlet.execution.SuiteFixtures.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Published ClickBench tails on the slice tables. The checker compares the two execution paths
 * and, where a value is pinned, folds the slice. It does not sort outside the engine.
 */
class TestSqlPins extends AnyFlatSpec with Matchers with SqlBatch:

  "query 7" should "order the adv engine counts" in {
    val (rows, rowPath, shape) = both(
      """select AdvEngineID, count(*) from hits
        |where AdvEngineID <> 0 group by AdvEngineID
        |order by count(*) desc""".stripMargin,
      Map("hits" -> ClickBenchSlice.scan()),
    )
    shape shouldBe "WideSort(WideGroupList(WideFilter0(Scan)))"
    val counts = advCounts(ClickBenchSlice.scan().collect(), dropZero = true)
    sameGroups(rows, counts, intAt)
    sameGroups(rowPath, counts, intAt)
    descending(rows.map(row => longAt(row, 1))) shouldBe true
    descending(rowPath.map(row => longAt(row, 1))) shouldBe true
  }

  "query 9" should "limit the region average" in {
    val (rows, rowPath, shape) = both(
      """select RegionID, sum(AdvEngineID), count(*) as c, avg(ResolutionWidth),
        |count(distinct UserID) from hits group by RegionID
        |order by c desc limit 10""".stripMargin,
      Map("hits" -> ClickBenchSlice.regionHits()),
    )
    // The int average sums the column itself, so nothing is computed below the group.
    shape shouldBe "WideProject(WideLimit(WideSort(WideCompute(WideProject(WideGroupList(WideGroupList(Scan)))))))"
    sameBag(rows, rowPath)
    rows.length shouldBe 5
    rows.map(row => intAt(row, 0)).toSet shouldBe Set(0, 1, 2, 3, 4)
    rows.map(row => longAt(row, 2)) shouldBe List(820L, 819L, 819L, 819L, 819L)
    intAt(rows.lift(0).getOrElse(fail("expected a region")), 0) shouldBe 0
  }

  "query 12" should "limit phrases by count" in {
    val (rows, rowPath, shape) = both(
      """select SearchPhrase, count(*) as c from hits
        |where SearchPhrase <> '' group by SearchPhrase
        |order by c desc limit 10""".stripMargin,
      Map("hits" -> ClickBenchSlice.phrases()),
    )
    shape shouldBe "WideProject(WideLimit(WideSort(WideGroupList(WideFilter3(Scan)))))"
    val counts = textCounts(ClickBenchSlice.phrases().collect(), 3)
    sameGroups(rows, counts, textAt)
    sameGroups(rowPath, counts, textAt)
    descending(rows.map(row => longAt(row, 1))) shouldBe true
    descending(rowPath.map(row => longAt(row, 1))) shouldBe true
  }

  "query 15" should "limit users by count" in {
    val (rows, rowPath, shape) = both(
      """select UserID, count(*) from hits group by UserID
        |order by count(*) desc limit 10""".stripMargin,
      Map("hits" -> ClickBenchSlice.scan()),
    )
    shape shouldBe "WideLimit(WideSort(WideGroupList(Scan)))"
    // Every count is 1. WideGroup order is not a contract, so the ten keys differ by kernel.
    limitedCounts(rows, 1)
    limitedCounts(rowPath, 1)
  }

  "query 17" should "limit two keys without an order" in {
    val (rows, rowPath, shape) = both(
      """select UserID, SearchPhrase, count(*) from hits
        |group by UserID, SearchPhrase limit 10""".stripMargin,
      Map("hits" -> ClickBenchSlice.phrases()),
    )
    shape shouldBe "WideLimit(WideGroupList(Scan))"
    // No order by. Each kernel keeps ten groups from its own group order.
    limitedCounts(rows, 2)
    limitedCounts(rowPath, 2)
  }

  "query 22" should "limit two string mins" in {
    val (rows, rowPath, shape) = both(
      """select SearchPhrase, min(URL), min(Title), count(*) as c, count(distinct UserID)
        |from hits where Title like '%Google%' and URL not like '%.google.%'
        |and SearchPhrase <> ''
        |group by SearchPhrase order by c desc limit 10""".stripMargin,
      Map("hits" -> ClickBenchSlice.searchHits()),
    )
    shape shouldBe "WideProject(WideLimit(WideSort(WideProject(WideGroupList(WideGroupList(WideFilter3(WideFilter4(WideFilter5(Scan)))))))))"
    sameOrder(rows, rowPath)
    rows.length should be >= 1
    rows.length should be <= 10
    descending(rows.map(row => longAt(row, 3))) shouldBe true
  }

  "query 26" should "sort by EventTime before the project" in {
    val (rows, rowPath, shape) = both(
      """select SearchPhrase from hits where SearchPhrase <> ''
        |order by EventTime, SearchPhrase limit 10""".stripMargin,
      Map("hits" -> ClickBenchSlice.timedPhrases()),
    )
    /* timedPhrases is already sorted by EventTime, SearchPhrase; the query sort fuses into that
     * one. */
    shape shouldBe "WideProject(WideLimit(WideSort(WideFilter1(WideFilter1(Scan)))))"
    sameOrder(rows, rowPath)
    val hand = ClickBenchSlice.timedPhrases().collect().toList.take(10).map(row => textAt(row, 1))
    rows.map(row => textAt(row, 0)) shouldBe hand
  }

  /**
   * CounterID is 62 when the row index modulo 8 is 1, which is 512 rows, and 482 of those have a
   * non-empty URL. The published threshold is `count(*) > 100000`. That cannot fire on 4096 rows,
   * so the pin uses 400. Every CounterID group of a non-empty URL is above 400.
   */
  "query 27" should "average URL length by CounterID" in {
    val (rows, rowPath, shape) = both(
      """select CounterID, avg(length(URL)) as l, count(*) as c from hits
        |where URL <> '' group by CounterID
        |having count(*) > 400 order by l desc limit 25""".stripMargin,
      Map("hits" -> ClickBenchSlice.countedUrls()),
    )
    // HAVING count(*) filters a group column, so it sits under the three avg computes.
    shape shouldBe "WideProject(WideLimit(WideSort(WideCompute(WideFilter1(WideGroupList(WideCompute(WideFilter3(Scan))))))))"
    sameBag(rows, rowPath)
    rows.length shouldBe 8
    val expected = urlAverages(ClickBenchSlice.countedUrls().collect())
    rows.foreach { row =>
      val key = intAt(row, 0)
      val (average, count) = expected.getOrElse(key, fail(s"missing group $key"))
      doubleAt(row, 1) shouldBe average
      longAt(row, 2) shouldBe count
      count should be > 400L
    }
    rows.exists(row => intAt(row, 0) == 62) shouldBe true
    expected.getOrElse(62, fail("missing CounterID 62"))._2 shouldBe 482L
    descendingDoubles(rows.map(row => doubleAt(row, 1))) shouldBe true
  }

  "query 33" should "limit URLs by count" in {
    val (rows, rowPath, shape) = both(
      """select URL, count(*) as c from hits group by URL
        |order by c desc limit 10""".stripMargin,
      Map("hits" -> ClickBenchSlice.urls()),
    )
    shape shouldBe "WideProject(WideLimit(WideSort(WideGroupList(Scan))))"
    val counts = textCountsWithNull(ClickBenchSlice.urls().collect(), 3)
    sameGroups(rows, counts, textKeyAt)
    sameGroups(rowPath, counts, textKeyAt)
    descending(rows.map(row => longAt(row, 1))) shouldBe true
    descending(rowPath.map(row => longAt(row, 1))) shouldBe true
  }

  "having" should "keep groups above the count" in {
    val (rows, rowPath, shape) = both(
      """select AdvEngineID, count(*) from hits group by AdvEngineID
        |having count(*) > 400""".stripMargin,
      Map("hits" -> ClickBenchSlice.scan()),
    )
    shape shouldBe "WideFilter1(WideGroupList(Scan))"
    val counts = advCounts(ClickBenchSlice.scan().collect(), dropZero = false)
    sameGroups(rows, counts, intAt)
    sameGroups(rowPath, counts, intAt)
    rows.map(row => longAt(row, 1)).forall(count => count > 400L) shouldBe true
  }

  "having and" should "combine count and max" in {
    val (rows, rowPath, shape) = both(
      """select AdvEngineID, count(*) from hits group by AdvEngineID
        |having count(*) > 400 and max(AdvEngineID) < 4""".stripMargin,
      Map("hits" -> ClickBenchSlice.scan()),
    )
    shape shouldBe "WideProject(WideFilter2(WideFilter1(WideGroupList(Scan))))"
    rows.map(row => intAt(row, 0)).toSet shouldBe Set(0, 1, 2, 3)
    rowPath.map(row => intAt(row, 0)).toSet shouldBe Set(0, 1, 2, 3)
  }

  "extract year" should "read a day and an epoch" in {
    val july = dayOf("2013-07-01")
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("EventDate", Array(0, -1, july, 0), Array(true, true, true, false)),
        WideInput.nullableLongs(
          "EventTime",
          Array(0L, -1L, 0L, -1L),
          Array(true, true, true, false),
        ),
      ),
      1,
    )
    val (rows, rowPath, shape) = both(
      "select extract(year from EventDate), extract(year from EventTime) from hits",
      Map("hits" -> table),
    )
    val expected = List(
      Vector(Cell.Int32(1970), Cell.Int32(1970)),
      Vector(Cell.Int32(1969), Cell.Int32(1969)),
      Vector(Cell.Int32(2013), Cell.Int32(1970)),
      Vector(Cell.Null, Cell.Null),
    )
    shape shouldBe "WideCompute(Scan)"
    rows.map(_.cells) shouldBe expected
    rowPath.map(_.cells) shouldBe expected
  }

  "extract year" should "group an int32 day" in {
    val july = dayOf("2013-07-01")
    val table = DatasetPlans.ofColumns(
      Vector(WideInput.ints("EventDate", Array(0, 0, -1, july))),
      1,
    )
    val (rows, rowPath, shape) = both(
      """select extract(year from EventDate), count(*)
        |from hits group by extract(year from EventDate)""".stripMargin,
      Map("hits" -> table),
    )
    val expected = Set(
      Vector(Cell.Int32(1970), Cell.Int64(2L)),
      Vector(Cell.Int32(1969), Cell.Int64(1L)),
      Vector(Cell.Int32(2013), Cell.Int64(1L)),
    )
    shape shouldBe "WideGroupList(WideCompute(Scan))"
    rows.map(_.cells).toSet shouldBe expected
    rowPath.map(_.cells).toSet shouldBe expected
  }

  "ninety days" should "subtract from the first" in {
    val start = dayOf("1998-12-01")
    val earlier = DateRule.minusDays(start, 90)
    val table = DatasetPlans.ofColumns(
      Vector(WideInput.ints("shipdate", Array(earlier - 1, earlier, start))),
      1,
    )
    counted(
      """select count(*) from lineitem
        |where shipdate >= date '1998-12-01' - interval '90' day
        |and shipdate < date '1998-12-01'""".stripMargin,
      Map("lineitem" -> table),
    ) shouldBe 1L
  }

  "a month from the second" should "stay out" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "select count(*) from tiny where id < date '1995-09-02' + interval '1' month",
        Map("tiny" -> tiny()),
      )
    }
    thrown.getMessage should include("a month interval needs the first of the month")
  }

  "a subtracted month" should "stay out" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "select count(*) from tiny where id >= date '1995-07-01' - interval '1' month",
        Map("tiny" -> tiny()),
      )
    }
    thrown.getMessage should include("that interval is not supported")
  }

  "a column plus a month" should "stay out" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select id + interval '1' month from tiny", Map("tiny" -> tiny()))
    }
    thrown.getMessage should include("an interval")
  }

  "dated hits" should "place 1984 EventDate values in July 2013" in {
    val start = dayOf("2013-07-01")
    val end = dayOf("2013-07-31")
    val inside = ClickBenchSlice.datedHits().collect().count { row =>
      row.cells.lift(5) match
        case Some(Cell.Int32(day)) if day >= start && day <= end => true
        case _ => false
    }
    inside shouldBe 1984
  }

  /**
   * CounterID is 62 on 512 rows (`index % 8 == 1`). DontCountHits is 0 on an odd index and
   * IsRefresh is 0 unless `index % 4 == 0`, so all 512 also pass both flags. July keeps 233
   * non-empty URLs.
   */
  "query 36" should "limit URLs inside July 2013" in {
    val hits = ClickBenchSlice.datedHits().collect()
    hits.count(row => intAt(row, 7) == 62) shouldBe 512
    hits.count(row => intAt(row, 8) == 0) should be > 0
    hits.count(row => intAt(row, 8) != 0) should be > 0
    hits.count(row => intAt(row, 9) == 0) should be > 0
    hits.count(row => intAt(row, 9) != 0) should be > 0
    val (rows, rowPath, shape) = both(pageSql("URL"), Map("hits" -> ClickBenchSlice.datedHits()))
    shape shouldBe
      "WideProject(WideLimit(WideSort(WideGroupList(WideFilter3(WideFilter9(WideFilter8(WideFilter5(WideFilter5(WideFilter7(Scan))))))))))"
    val expected = textCountsInJuly(hits, 3)
    expected.values.foldLeft(0L)(_ + _) shouldBe 233L
    pinnedTop(rows, expected)
    pinnedTop(rowPath, expected)
  }

  // Title uses the same CounterID, DontCountHits, and IsRefresh filters. July keeps 235 titles.
  "query 37" should "limit titles inside July 2013" in {
    val (rows, rowPath, shape) = both(pageSql("Title"), Map("hits" -> ClickBenchSlice.datedHits()))
    shape shouldBe
      "WideProject(WideLimit(WideSort(WideGroupList(WideFilter4(WideFilter9(WideFilter8(WideFilter5(WideFilter5(WideFilter7(Scan))))))))))"
    val expected = textCountsInJuly(ClickBenchSlice.datedHits().collect(), 4)
    expected.values.foldLeft(0L)(_ + _) shouldBe 235L
    pinnedTop(rows, expected)
    pinnedTop(rowPath, expected)
  }

  /**
   * The published offset is 1000. July 14 and 15 keep 16 CounterID 62 rows, one per minute, so the
   * pin skips 5.
   */
  "query 42" should "offset truncated minutes" in {
    val tables = Map("hits" -> ClickBenchSlice.datedHits())
    val (page, rowPage, shape) = both(minuteSql(skip = true), tables)
    val (full, rowFull, _) = both(minuteSql(skip = false), tables)
    shape shouldBe "WideProject(WideLimit(5,WideSort(WideGroupList(WideCompute(WideFilter8(WideFilter9(WideFilter5(WideFilter5(WideFilter7(Scan))))))))))"
    sameOrder(page, rowPage)
    sameOrder(full, rowFull)
    page.map(_.cells) shouldBe full.slice(5, 15).map(_.cells)
    rowPage.map(_.cells) shouldBe rowFull.slice(5, 15).map(_.cells)
    val start = dayOf("2013-07-14")
    val end = dayOf("2013-07-15")
    val expected = minuteCounts(ClickBenchSlice.datedHits().collect(), start, end)
    full.length shouldBe 16
    page.length shouldBe 10
    ascending(full.map(row => longAt(row, 0))) shouldBe true
    full.foreach { row =>
      val key = longAt(row, 0)
      longAt(row, 1) shouldBe expected.getOrElse(key, fail(s"missing minute $key"))
    }
    expected.values.foldLeft(0L)(_ + _) should be < ClickBenchSlice.countAll
  }

  "a column count" should "skip nulls" in {
    val present = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array(1, 2, 3, 0), Array(true, false, true, true)),
      ),
      2,
    )
    val tables = Map("tiny" -> present)
    counted("select count(id) from tiny", tables) shouldBe 3L
    counted("select count(*) from tiny", tables) shouldBe 4L
    EngineConfig.set(base.copy(columnarExecution = true))
    Sql.run("select count(id) from tiny", tables) match
      case QueryResult.Value(Some(_), rows) =>
        val plan = rows.plan
        PhysicalPlanner.lower(plan) should not be Option.empty[String]
      case QueryResult.Value(None, _) => fail("expected a value")
      case QueryResult.Rows(_) => fail("expected a value")
    val measured = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 1, 2)),
        WideInput.nullableInts("v", Array(4, 0, 0), Array(true, false, false)),
      ),
      2,
    )
    val (found, plain, shape) = both(
      "select id, count(*) as rows, count(v) as present from measured group by id order by id",
      Map("measured" -> measured),
    )
    shape should include("WideGroupList")
    found.map(_.cells) shouldBe plain.map(_.cells)
    found.map(_.cells) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(2L), Cell.Int64(1L)),
      Vector(Cell.Int32(2), Cell.Int64(1L), Cell.Int64(0L)),
    )
  }

  "an empty global group" should "emit one null row" in {
    val tables = Map(
      "t" -> DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array.empty[Int])), 2),
    )
    val (sums, rowSums, _) = both("select sum(id), count(*), min(id) from t", tables)
    sums.map(_.cells) shouldBe rowSums.map(_.cells)
    sums.lift(0).map(_.cells) shouldBe Some(Vector(Cell.Null, Cell.Int64(0L), Cell.Null))
    val (averages, rowAverages, _) = both("select avg(id) from t", tables)
    averages.map(_.cells) shouldBe rowAverages.map(_.cells)
    averages.lift(0).map(_.cells) shouldBe Some(Vector(Cell.Null))
  }

  "a null measure" should "leave the average" in {
    val mixed = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 1, 1, 2, 2)),
        WideInput.nullableInts("n", Array(2, 0, 4, 2, 4), Array(true, false, true, true, true)),
      ),
      2,
    )
    val tables = Map("t" -> mixed)
    val (rows, rowPath, _) = both("select avg(n) from t", tables)
    rows.map(_.cells) shouldBe rowPath.map(_.cells)
    rows.lift(0).map(_.cells) shouldBe Some(Vector(Cell.Float64(3.0)))
    val (beside, rowBeside, _) = both(
      "select avg(n) as average, count(n) as present, count(*) as rows from t",
      tables,
    )
    beside.map(_.cells) shouldBe rowBeside.map(_.cells)
    beside.lift(0).map(_.cells) shouldBe Some(
      Vector(Cell.Float64(3.0), Cell.Int64(4L), Cell.Int64(5L)),
    )
    val (grouped, rowGrouped, _) = both(
      "select id, avg(n) from t group by id order by id",
      tables,
    )
    grouped.map(_.cells) shouldBe rowGrouped.map(_.cells)
    grouped.map(_.cells) shouldBe List(
      Vector(Cell.Int32(1), Cell.Float64(3.0)),
      Vector(Cell.Int32(2), Cell.Float64(3.0)),
    )
    val empty = DatasetPlans.ofColumns(
      Vector(WideInput.nullableInts("n", Array(0, 0), Array(false, false))),
      2,
    )
    val (missing, rowMissing, _) = both("select avg(n) from t", Map("t" -> empty))
    missing.map(_.cells) shouldBe rowMissing.map(_.cells)
    missing.lift(0).map(_.cells) shouldBe Some(Vector(Cell.Null))
  }

  "a correlated average" should "skip a null measure" in {
    val buyer = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("part", Array(1, 2)),
        WideInput.ints("qty", Array(2, 9)),
      ),
      2,
    )
    val sale = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("part", Array(1, 1, 1, 2, 2)),
        WideInput.nullableInts(
          "qty",
          Array(2, 0, 4, 0, 0),
          Array(true, false, true, false, false),
        ),
      ),
      2,
    )
    val sql =
      """select part from buyer where qty < (
        |select avg(qty) from sale where sale.part = buyer.part)
        |order by part""".stripMargin
    val (rows, rowPath, _) = both(sql, Map("buyer" -> buyer, "sale" -> sale))
    rows.map(_.cells) shouldBe rowPath.map(_.cells)
    rows.map(_.cells) shouldBe List(Vector(Cell.Int32(1)))
  }

  "select star" should "keep column order" in {
    val tables = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("a", Array(1, 2)),
          WideInput.strings("b", Array("x", "y")),
        ),
        1,
      ),
    )
    val (rows, rowPath, shape) = both("select * from t", tables)
    shape shouldBe "Scan"
    rows.map(_.cells) shouldBe rowPath.map(_.cells)
    rows.map(_.cells) shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("x")),
      Vector(Cell.Int32(2), Cell.Utf8("y")),
    )
  }

  "a star beside a column" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select *, id from tiny", Map("tiny" -> tiny()))
    }
    thrown.getMessage should include("a star")
  }

  "a qualified star" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select nope.* from tiny", Map("tiny" -> tiny()))
    }
    thrown.getMessage should include("a qualified star")
  }

  private def counted(sql: String, tables: Map[String, Dataset[Row]]): Long =
    def read(columnar: Boolean): Long =
      EngineConfig.set(base.copy(columnarExecution = columnar))
      Sql.run(sql, tables) match
        case QueryResult.Value(Some(result), _) => result
        case QueryResult.Value(None, _) => fail(s"expected a value: $sql")
        case QueryResult.Rows(_) => fail(s"expected a value: $sql")
    val columnar = read(true)
    val rows = read(false)
    columnar shouldBe rows
    columnar

  protected override def both(
      sql: String,
      tables: Map[String, Dataset[Row]],
  ): (List[Row], List[Row], String) =
    def read(columnar: Boolean): (List[Row], String) =
      EngineConfig.set(base.copy(columnarExecution = columnar))
      Sql.run(sql, tables) match
        case QueryResult.Rows(rows) =>
          val shape = PhysicalPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
          if columnar then shape should not be "none"
          (rows.collect().toList, shape)
        case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")
        case QueryResult.Value(None, _) => fail("expected a scalar value")
    val columnar = read(true)
    val rows = read(false)
    (columnar._1, rows._1, columnar._2)

  private def sameOrder(left: List[Row], right: List[Row]): Unit =
    left.map(_.cells) shouldBe right.map(_.cells)

  /** Values match; order may differ when a sort key ties after a hash group. */
  private def sameBag(left: List[Row], right: List[Row]): Unit =
    left.map(_.cells).sortBy(_.toString) shouldBe right.map(_.cells).sortBy(_.toString)

  private def limitedCounts(rows: List[Row], countAt: Int): Unit =
    rows.length shouldBe 10
    rows.map(row => longAt(row, countAt)) shouldBe List.fill(10)(1L)

  private def sameGroups[K](
      rows: List[Row],
      expected: Map[K, Long],
      keyOf: (Row, Int) => K,
  ): Unit =
    rows.map(row => keyOf(row, 0) -> longAt(row, 1)).toMap shouldBe expected

  private def advCounts(rows: Iterable[Row], dropZero: Boolean): Map[Int, Long] =
    rows.foldLeft(Map.empty[Int, Long]) { (acc, row) =>
      row.cells.lift(0) match
        case Some(Cell.Int32(key)) if !dropZero || key != 0 =>
          acc.updated(key, acc.getOrElse(key, 0L) + 1L)
        case _ => acc
    }

  private def textCountsWithNull(rows: Iterable[Row], ordinal: Int): Map[Option[String], Long] =
    rows.foldLeft(Map.empty[Option[String], Long]) { (acc, row) =>
      row.cells.lift(ordinal) match
        case Some(Cell.Utf8(text)) =>
          acc.updated(Some(text), acc.getOrElse(Some(text), 0L) + 1L)
        case Some(Cell.Null) =>
          acc.updated(None, acc.getOrElse(None, 0L) + 1L)
        case _ => acc
    }

  private def textKeyAt(row: Row, ordinal: Int): Option[String] = row.cells.lift(ordinal) match
    case Some(Cell.Utf8(value)) => Some(value)
    case Some(Cell.Null) => None
    case _ => fail(s"missing text at $ordinal")

  private def textCounts(rows: Iterable[Row], ordinal: Int): Map[String, Long] =
    rows.foldLeft(Map.empty[String, Long]) { (acc, row) =>
      row.cells.lift(ordinal) match
        case Some(Cell.Utf8(text)) =>
          acc.updated(text, acc.getOrElse(text, 0L) + 1L)
        case _ => acc
    }

  private def urlAverages(rows: Iterable[Row]): Map[Int, (Double, Long)] =
    rows
      .foldLeft(Map.empty[Int, (Long, Long)]) { (acc, row) =>
        (row.cells.lift(4), row.cells.lift(3)) match
          case (Some(Cell.Int32(key)), Some(Cell.Utf8(url))) if url.nonEmpty =>
            val (sum, count) = acc.getOrElse(key, (0L, 0L))
            acc.updated(key, (sum + url.length.toLong, count + 1L))
          case _ => acc
      }
      .map { case (key, (sum, count)) =>
        key -> (sum.toDouble / count.toDouble, count)
      }

  private def descending(counts: List[Long]): Boolean =
    counts
      .foldLeft(Option(Long.MaxValue)) { (previous, count) =>
        previous match
          case Some(prior) if count <= prior => Some(count)
          case _ => None
      }
      .isDefined

  private def descendingDoubles(values: List[Double]): Boolean =
    values
      .foldLeft(Option(Double.PositiveInfinity)) { (previous, value) =>
        previous match
          case Some(prior) if value <= prior => Some(value)
          case _ => None
      }
      .isDefined

  private def intAt(row: Row, ordinal: Int): Int = row.cells.lift(ordinal) match
    case Some(Cell.Int32(value)) => value
    case _ => fail(s"missing int at $ordinal")

  private def longAt(row: Row, ordinal: Int): Long = row.cells.lift(ordinal) match
    case Some(Cell.Int64(value)) => value
    case _ => fail(s"missing long at $ordinal")

  private def doubleAt(row: Row, ordinal: Int): Double = row.cells.lift(ordinal) match
    case Some(Cell.Float64(value)) => value
    case _ => fail(s"missing double at $ordinal")

  private def textAt(row: Row, ordinal: Int): String = row.cells.lift(ordinal) match
    case Some(Cell.Utf8(value)) => value
    case _ => fail(s"missing text at $ordinal")

  private def dayOf(text: String): Int =
    DateRule.parseDay(text) match
      case Some(day) => day
      case None => fail(s"$text is not a date")

  private def pageSql(column: String): String =
    s"""select $column, count(*) as PageViews from hits
       |where CounterID = 62 and EventDate >= '2013-07-01' and EventDate <= '2013-07-31'
       |and DontCountHits = 0 and IsRefresh = 0 and $column <> ''
       |group by $column order by PageViews desc limit 10""".stripMargin

  private def minuteSql(skip: Boolean): String =
    val tail = if skip then "limit 10 offset 5" else "limit 100"
    s"""select date_trunc('minute', EventTime) as M, count(*) as PageViews from hits
       |where CounterID = 62 and EventDate >= '2013-07-14' and EventDate <= '2013-07-15'
       |and IsRefresh = 0 and DontCountHits = 0
       |group by date_trunc('minute', EventTime)
       |order by date_trunc('minute', EventTime) $tail""".stripMargin

  private def pinnedTop(rows: List[Row], expected: Map[String, Long]): Unit =
    expected.size should be > 1
    val shown = rows.map(row => textAt(row, 0) -> longAt(row, 1))
    shown.foreach { case (key, count) =>
      count shouldBe expected.getOrElse(key, fail(s"missing $key"))
    }
    descending(shown.map { case (_, count) => count }) shouldBe true
    val least = shown.foldLeft(Long.MaxValue) { case (low, (_, count)) =>
      if count < low then count else low
    }
    val keys = shown.map { case (key, _) => key }.toSet
    expected.foreachEntry { (key, count) =>
      if !keys.contains(key) then count should be <= least
    }
    if expected.size > 10 then rows.length shouldBe 10 else rows.length shouldBe expected.size

  private def textCountsInJuly(rows: Iterable[Row], keyAt: Int): Map[String, Long] =
    val start = dayOf("2013-07-01")
    val end = dayOf("2013-07-31")
    rows.foldLeft(Map.empty[String, Long]) { (acc, row) =>
      keptText(row, keyAt, start, end) match
        case Some(text) => acc.updated(text, acc.getOrElse(text, 0L) + 1L)
        case None => acc
    }

  private def keptText(row: Row, keyAt: Int, start: Int, end: Int): Option[String] =
    (
      row.cells.lift(7),
      row.cells.lift(8),
      row.cells.lift(9),
      row.cells.lift(5),
      row.cells.lift(keyAt),
    ) match
      case (
            Some(Cell.Int32(counter)),
            Some(Cell.Int32(dont)),
            Some(Cell.Int32(refresh)),
            Some(Cell.Int32(day)),
            Some(Cell.Utf8(text)),
          )
          if counter == 62 && dont == 0 && refresh == 0 && day >= start && day <= end &&
            text.nonEmpty =>
        Some(text)
      case _ => None

  private def minuteCounts(rows: Iterable[Row], start: Int, end: Int): Map[Long, Long] =
    rows.foldLeft(Map.empty[Long, Long]) { (acc, row) =>
      (
        row.cells.lift(7),
        row.cells.lift(8),
        row.cells.lift(9),
        row.cells.lift(5),
        row.cells.lift(6),
      ) match
        case (
              Some(Cell.Int32(counter)),
              Some(Cell.Int32(dont)),
              Some(Cell.Int32(refresh)),
              Some(Cell.Int32(day)),
              Some(Cell.Int64(epoch)),
            ) if counter == 62 && dont == 0 && refresh == 0 && day >= start && day <= end =>
          acc.updated(epoch, acc.getOrElse(epoch, 0L) + 1L)
        case _ => acc
    }

  private def ascending(values: List[Long]): Boolean =
    values
      .foldLeft(Option(Long.MinValue)) { (previous, value) =>
        previous match
          case Some(prior) if value > prior => Some(value)
          case _ => None
      }
      .isDefined
