package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}
import com.ewoodbury.scarlet.support.Check

/**
 * One row for ClickBench 0-42 and TPC-H 1-22.
 *
 * An accepted statement runs through [[Sql.run]] and matches a fold. The checker does not sort. A
 * rejected statement names the operator. Each note names its substitutions.
 */
object PublishedWalk:

  final case class Entry(id: String, note: String, attempt: Attempt)

  enum Attempt:
    case Value(
        sql: String,
        tables: () => Map[String, DistCollection[WideRow]],
        expected: () => Long,
    )
    case Ordered(
        sql: String,
        tables: () => Map[String, DistCollection[WideRow]],
        expected: () => Vector[Vector[Cell]],
    )
    case Bag(
        sql: String,
        tables: () => Map[String, DistCollection[WideRow]],
        expected: () => Vector[Vector[Cell]],
    )
    case Block(
        sql: String,
        tables: () => Map[String, DistCollection[WideRow]],
        operator: String,
    )

  def entries: Vector[Entry] = click ++ tpch

  def ran: Int = entries.count(entry => !blocked(entry))

  def blockers: Vector[String] =
    entries.flatMap { entry =>
      entry.attempt match
        case Attempt.Block(_, _, operator) => Vector(operator)
        case _ => Vector.empty[String]
    }.distinct

  def failures(): List[String] =
    val saved = ScarletConf.get
    try entries.flatMap(entry => check(entry, saved)).toList
    finally ScarletConf.set(saved)

  private val parts: Int = 1

  private def value(id: String, note: String, sql: String)(
      tables: => Map[String, DistCollection[WideRow]],
      expected: => Long,
  ): Entry = Entry(id, note, Attempt.Value(sql, () => tables, () => expected))

  private def ordered(id: String, note: String, sql: String)(
      tables: => Map[String, DistCollection[WideRow]],
      expected: => Vector[Vector[Cell]],
  ): Entry = Entry(id, note, Attempt.Ordered(sql, () => tables, () => expected))

  private def bag(id: String, note: String, sql: String)(
      tables: => Map[String, DistCollection[WideRow]],
      expected: => Vector[Vector[Cell]],
  ): Entry = Entry(id, note, Attempt.Bag(sql, () => tables, () => expected))

  private def block(id: String, note: String, sql: String, operator: String)(
      tables: => Map[String, DistCollection[WideRow]],
  ): Entry = Entry(id, note, Attempt.Block(sql, () => tables, operator))

  private def click: Vector[Entry] = Vector(
    value(
      "c0",
      "Count. TestSqlConvert query 0.",
      "select count(*) from hits",
    )(one("hits", ints("UserID", 1, 2, 3)), 3L),
    value(
      "c1",
      "Count where AdvEngineID is not 0. TestSqlConvert query 1.",
      "select count(*) from hits where AdvEngineID <> 0",
    )(one("hits", ints("AdvEngineID", 0, 1, 0)), 1L),
    block(
      "c2",
      "Ungrouped sum, count, and avg. The published statement stays one scan.",
      "select sum(AdvEngineID), count(*), avg(ResolutionWidth) from hits",
      "several aggregates need a group",
    )(one("hits", ints("AdvEngineID", 1), ints("ResolutionWidth", 2))),
    block(
      "c3",
      "Ungrouped avg. The slice divides a sum by a count instead.",
      "select avg(UserID) from hits",
      "avg needs a group",
    )(one("hits", longs("UserID", 1L))),
    value(
      "c4",
      "Distinct UserID. ClickBenchSlice query 4.",
      "select count(distinct UserID) from hits",
    )(one("hits", longs("UserID", 1L, 2L, 1L)), 2L),
    value(
      "c5",
      "Distinct SearchPhrase. ClickBenchSlice query 5.",
      "select count(distinct SearchPhrase) from hits",
    )(one("hits", strings("SearchPhrase", "a", "b", "a")), 2L),
    block(
      "c6",
      "Ungrouped min and max of EventDate. Two aggregates stay refused.",
      "select min(EventDate), max(EventDate) from hits",
      "several aggregates need a group",
    )(one("hits", ints("EventDate", 1, 2))),
    ordered(
      "c7",
      "TestSqlPins query 7. Group AdvEngineID and order by the count.",
      """select AdvEngineID, count(*) from hits
        |where AdvEngineID <> 0 group by AdvEngineID
        |order by count(*) desc""".stripMargin,
    )(
      one("hits", ints("AdvEngineID", 1, 1, 2, 0)),
      Vector(line(Cell.Int32(1), Cell.Int64(2L)), line(Cell.Int32(2), Cell.Int64(1L))),
    ),
    ordered(
      "c8",
      "Distinct users by RegionID. ClickBenchSlice query 8. Limit 10.",
      """select RegionID, count(distinct UserID) as u from hits
        |group by RegionID order by u desc limit 10""".stripMargin,
    )(
      one("hits", ints("RegionID", 1, 1, 2), longs("UserID", 10L, 11L, 10L)),
      Vector(line(Cell.Int32(1), Cell.Int64(2L)), line(Cell.Int32(2), Cell.Int64(1L))),
    ),
    ordered(
      "c9",
      "TestSqlPins query 9. Sum, count, average width, and distinct users by RegionID.",
      """select RegionID, sum(AdvEngineID), count(*) as c, avg(ResolutionWidth),
        |count(distinct UserID) from hits group by RegionID
        |order by c desc limit 10""".stripMargin,
    )(
      one(
        "hits",
        ints("RegionID", 0, 0, 1),
        ints("AdvEngineID", 1, 1, 4),
        ints("ResolutionWidth", 10, 30, 10),
        longs("UserID", 10L, 11L, 12L),
      ),
      Vector(
        line(Cell.Int32(0), Cell.Int64(2L), Cell.Int64(2L), Cell.Float64(20.0), Cell.Int64(2L)),
        line(Cell.Int32(1), Cell.Int64(4L), Cell.Int64(1L), Cell.Float64(10.0), Cell.Int64(1L)),
      ),
    ),
    ordered(
      "c10",
      "Distinct users by MobilePhoneModel. An empty model is dropped.",
      """select MobilePhoneModel, count(distinct UserID) as u from hits
        |where MobilePhoneModel <> '' group by MobilePhoneModel
        |order by u desc limit 10""".stripMargin,
    )(
      one(
        "hits",
        strings("MobilePhoneModel", "", "m", "m", "n"),
        longs("UserID", 1L, 2L, 3L, 4L),
      ),
      Vector(line(Cell.Utf8("m"), Cell.Int64(2L)), line(Cell.Utf8("n"), Cell.Int64(1L))),
    ),
    ordered(
      "c11",
      "Two string keys and a distinct user count. ClickBenchSlice query 11.",
      """select SearchPhrase, MobilePhoneModel, count(distinct UserID) as u from hits
        |group by SearchPhrase, MobilePhoneModel
        |order by u desc, SearchPhrase limit 10""".stripMargin,
    )(
      one(
        "hits",
        strings("SearchPhrase", "p", "p", "q"),
        strings("MobilePhoneModel", "m", "m", "n"),
        longs("UserID", 1L, 2L, 3L),
      ),
      Vector(
        line(Cell.Utf8("p"), Cell.Utf8("m"), Cell.Int64(2L)),
        line(Cell.Utf8("q"), Cell.Utf8("n"), Cell.Int64(1L)),
      ),
    ),
    ordered(
      "c12",
      "TestSqlPins query 12. Phrase counts, ordered, limit 10.",
      """select SearchPhrase, count(*) as c from hits
        |where SearchPhrase <> '' group by SearchPhrase
        |order by c desc limit 10""".stripMargin,
    )(
      one("hits", strings("SearchPhrase", "a", "a", "b", "")),
      Vector(line(Cell.Utf8("a"), Cell.Int64(2L)), line(Cell.Utf8("b"), Cell.Int64(1L))),
    ),
    ordered(
      "c13",
      "Distinct users by SearchPhrase. ClickBenchSlice still records distinct as missing.",
      """select SearchPhrase, count(distinct UserID) as u from hits
        |where SearchPhrase <> '' group by SearchPhrase
        |order by u desc limit 10""".stripMargin,
    )(
      one(
        "hits",
        strings("SearchPhrase", "a", "a", "b", ""),
        longs("UserID", 1L, 2L, 3L, 4L),
      ),
      Vector(line(Cell.Utf8("a"), Cell.Int64(2L)), line(Cell.Utf8("b"), Cell.Int64(1L))),
    ),
    ordered(
      "c14",
      "SearchEngineID and SearchPhrase. ClickBenchSlice query 14.",
      """select SearchEngineID, SearchPhrase, count(*) as c from hits
        |where SearchPhrase <> '' group by SearchEngineID, SearchPhrase
        |order by c desc, SearchEngineID limit 10""".stripMargin,
    )(
      one(
        "hits",
        ints("SearchEngineID", 1, 1, 2, 2),
        strings("SearchPhrase", "a", "a", "b", ""),
      ),
      Vector(
        line(Cell.Int32(1), Cell.Utf8("a"), Cell.Int64(2L)),
        line(Cell.Int32(2), Cell.Utf8("b"), Cell.Int64(1L)),
      ),
    ),
    ordered(
      "c15",
      "TestSqlPins query 15. User counts are not all one, so the order is fixed.",
      """select UserID, count(*) from hits group by UserID
        |order by count(*) desc limit 10""".stripMargin,
    )(
      one("hits", longs("UserID", 5L, 5L, 7L)),
      Vector(line(Cell.Int64(5L), Cell.Int64(2L)), line(Cell.Int64(7L), Cell.Int64(1L))),
    ),
    ordered(
      "c16",
      "UserID and SearchPhrase. ClickBenchSlice query 16.",
      """select UserID, SearchPhrase, count(*) from hits
        |group by UserID, SearchPhrase
        |order by count(*) desc, UserID limit 10""".stripMargin,
    )(
      one(
        "hits",
        longs("UserID", 5L, 5L, 7L),
        strings("SearchPhrase", "a", "a", "b"),
      ),
      Vector(
        line(Cell.Int64(5L), Cell.Utf8("a"), Cell.Int64(2L)),
        line(Cell.Int64(7L), Cell.Utf8("b"), Cell.Int64(1L)),
      ),
    ),
    bag(
      "c17",
      "TestSqlPins query 17. Limit 10 without an order. The fold is a bag.",
      """select UserID, SearchPhrase, count(*) from hits
        |group by UserID, SearchPhrase limit 10""".stripMargin,
    )(
      one(
        "hits",
        longs("UserID", 5L, 5L, 7L),
        strings("SearchPhrase", "a", "a", "b"),
      ),
      Vector(
        line(Cell.Int64(5L), Cell.Utf8("a"), Cell.Int64(2L)),
        line(Cell.Int64(7L), Cell.Utf8("b"), Cell.Int64(1L)),
      ),
    ),
    ordered(
      "c18",
      "TestSqlConvert minute. One key. The published three keys stay out.",
      """select extract(minute from EventTime) as m, count(*) from hits
        |group by extract(minute from EventTime) order by m""".stripMargin,
    )(
      one("hits", longs("EventTime", 0L, 60L, 60L)),
      Vector(line(Cell.Int32(0), Cell.Int64(1L)), line(Cell.Int32(1), Cell.Int64(2L))),
    ),
    ordered(
      "c19",
      "TestSqlConvert query 19. UserID 7 stands in for the published literal.",
      "select UserID from hits where UserID = 7 order by UserID",
    )(
      one("hits", longs("UserID", 7L, 8L)),
      Vector(line(Cell.Int64(7L))),
    ),
    value(
      "c20",
      "URL like %google%. ClickBenchSlice query 20. A null URL is dropped.",
      "select count(*) from hits where URL like '%google%'",
    )(
      one(
        "hits",
        WideInput.nullableStrings(
          "URL",
          Array("google", "agoogle", "other", ""),
          Array(true, true, true, false),
        ),
      ),
      2L,
    ),
    ordered(
      "c21",
      "TestSqlConvert like and min. Phrase, min URL, and count.",
      """select SearchPhrase, min(URL), count(*) as c from hits
        |where URL like '%google%' and SearchPhrase <> ''
        |group by SearchPhrase order by c desc limit 10""".stripMargin,
    )(
      one(
        "hits",
        strings("SearchPhrase", "p", "p", "q", "", "r"),
        strings("URL", "zgoogle", "agoogle", "google", "google", "other"),
      ),
      Vector(
        line(Cell.Utf8("p"), Cell.Utf8("agoogle"), Cell.Int64(2L)),
        line(Cell.Utf8("q"), Cell.Utf8("google"), Cell.Int64(1L)),
      ),
    ),
    ordered(
      "c22",
      "TestSqlPins query 22. Two string mins on a few rows, not searchHits.",
      """select SearchPhrase, min(URL), min(Title), count(*) as c, count(distinct UserID)
        |from hits where Title like '%Google%' and URL not like '%.google.%'
        |and SearchPhrase <> ''
        |group by SearchPhrase order by c desc limit 10""".stripMargin,
    )(
      one(
        "hits",
        strings("SearchPhrase", "p", "p", "q", "", "r", "s"),
        strings(
          "URL",
          "http://a.com/x",
          "http://b.com/x",
          "http://c.com/x",
          "http://d.com/x",
          "http://x.google.com/y",
          "http://e.com/x",
        ),
        strings("Title", "Google", "Google Maps", "Google", "Google", "Google", "Other"),
        longs("UserID", 1L, 2L, 3L, 4L, 5L, 6L),
      ),
      Vector(
        line(
          Cell.Utf8("p"),
          Cell.Utf8("http://a.com/x"),
          Cell.Utf8("Google"),
          Cell.Int64(2L),
          Cell.Int64(2L),
        ),
        line(
          Cell.Utf8("q"),
          Cell.Utf8("http://c.com/x"),
          Cell.Utf8("Google"),
          Cell.Int64(1L),
          Cell.Int64(1L),
        ),
      ),
    ),
    block(
      "c23",
      "Select star, then order by EventTime. Star stays refused.",
      "select * from hits where URL like '%google%' order by EventTime limit 10",
      "AllColumns",
    )(
      one(
        "hits",
        strings("URL", "xgoogle"),
        longs("EventTime", 1L),
      ),
    ),
    ordered(
      "c24",
      "Non-empty SearchPhrase ordered by EventTime. The slice filter was greater than p1.",
      """select SearchPhrase from hits where SearchPhrase <> ''
        |order by EventTime limit 10""".stripMargin,
    )(
      one(
        "hits",
        strings("SearchPhrase", "b", "a", ""),
        longs("EventTime", 3L, 1L, 2L),
      ),
      Vector(line(Cell.Utf8("a")), line(Cell.Utf8("b"))),
    ),
    ordered(
      "c25",
      "Non-empty SearchPhrase ordered by the phrase. ClickBenchSlice query 25.",
      """select SearchPhrase from hits where SearchPhrase <> ''
        |order by SearchPhrase limit 10""".stripMargin,
    )(
      one("hits", strings("SearchPhrase", "b", "a", "")),
      Vector(line(Cell.Utf8("a")), line(Cell.Utf8("b"))),
    ),
    ordered(
      "c26",
      "TestSqlPins query 26. EventTime, then SearchPhrase ascending.",
      """select SearchPhrase from hits where SearchPhrase <> ''
        |order by EventTime, SearchPhrase limit 10""".stripMargin,
    )(
      one(
        "hits",
        strings("SearchPhrase", "b", "a", "c", ""),
        longs("EventTime", 1L, 1L, 2L, 0L),
      ),
      Vector(line(Cell.Utf8("a")), line(Cell.Utf8("b")), line(Cell.Utf8("c"))),
    ),
    ordered(
      "c27",
      "TestSqlPins query 27. AdvEngineID stands in for CounterID. The having threshold is 1.",
      """select AdvEngineID, avg(length(URL)) as l, count(*) as c from hits
        |where URL <> '' group by AdvEngineID
        |having count(*) > 1 order by l desc""".stripMargin,
    )(
      one(
        "hits",
        ints("AdvEngineID", 1, 1, 2, 1),
        strings("URL", "ab", "abcd", "x", ""),
      ),
      Vector(line(Cell.Int32(1), Cell.Float64(3.0), Cell.Int64(2L))),
    ),
    ordered(
      "c28",
      "TestSqlConvert host replace. The published average, having, order, and limit stay out.",
      s"""select regexp_replace(Referer, '${HostText.pattern}', '${HostText.replacement}')
         |from hits order by Referer""".stripMargin,
    )(
      {
        val referers = Vector("https://www.example.com/a", "http://news.example.com/b", "plain")
        one("hits", strings("Referer", referers*))
      }, {
        val referers = Vector("https://www.example.com/a", "http://news.example.com/b", "plain")
        referers.sorted.map(value => line(Cell.Utf8(HostText.extract(value))))
      },
    ),
    value(
      "c29",
      "TestSqlConvert query 29. One added literal. The other published sums stay out.",
      "select sum(ResolutionWidth + 11) from hits",
    )(one("hits", ints("ResolutionWidth", 1, 2)), 25L),
    ordered(
      "c30",
      "Two keys, count, sum, and average. ResolutionWidth stands in for IsRefresh.",
      """select SearchEngineID, ClientIP, count(*) as c, sum(ResolutionWidth), avg(ResolutionWidth)
        |from hits where SearchPhrase <> ''
        |group by SearchEngineID, ClientIP
        |order by c desc, SearchEngineID""".stripMargin,
    )(
      one(
        "hits",
        ints("SearchEngineID", 1, 1, 2, 1),
        longs("ClientIP", 10L, 10L, 20L, 10L),
        ints("ResolutionWidth", 2, 4, 6, 100),
        strings("SearchPhrase", "a", "b", "c", ""),
      ),
      Vector(
        line(Cell.Int32(1), Cell.Int64(10L), Cell.Int64(2L), Cell.Int64(6L), Cell.Float64(3.0)),
        line(Cell.Int32(2), Cell.Int64(20L), Cell.Int64(1L), Cell.Int64(6L), Cell.Float64(6.0)),
      ),
    ),
    ordered(
      "c31",
      "Two long keys, count, and sum. ResolutionWidth stands in for IsRefresh.",
      """select UserID, ClientIP, count(*) as c, sum(ResolutionWidth) from hits
        |group by UserID, ClientIP order by c desc, UserID""".stripMargin,
    )(
      one(
        "hits",
        longs("UserID", 1L, 1L, 3L),
        longs("ClientIP", 2L, 2L, 4L),
        ints("ResolutionWidth", 5, 7, 9),
      ),
      Vector(
        line(Cell.Int64(1L), Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(12L)),
        line(Cell.Int64(3L), Cell.Int64(4L), Cell.Int64(1L), Cell.Int64(9L)),
      ),
    ),
    ordered(
      "c32",
      "ClickBenchSlice query 32. Two int keys, ordered by the count.",
      """select AdvEngineID, RegionID, count(*) from hits
        |group by AdvEngineID, RegionID
        |order by count(*) desc, AdvEngineID""".stripMargin,
    )(
      one("hits", ints("AdvEngineID", 1, 1, 3), ints("RegionID", 2, 2, 4)),
      Vector(
        line(Cell.Int32(1), Cell.Int32(2), Cell.Int64(2L)),
        line(Cell.Int32(3), Cell.Int32(4), Cell.Int64(1L)),
      ),
    ),
    ordered(
      "c33",
      "TestSqlPins query 33. URL counts, ordered, limit 10.",
      """select URL, count(*) as c from hits group by URL
        |order by c desc limit 10""".stripMargin,
    )(
      one("hits", strings("URL", "b", "b", "a")),
      Vector(line(Cell.Utf8("b"), Cell.Int64(2L)), line(Cell.Utf8("a"), Cell.Int64(1L))),
    ),
    block(
      "c34",
      "Group by a constant and URL. The constant is a literal, not a column.",
      "select URL, count(*) from hits group by 1, URL",
      "LongValue",
    )(one("hits", strings("URL", "a"))),
    ordered(
      "c35",
      "ClickBenchSlice query 35. One key, ResolutionWidth minus 1. Four keys stay out.",
      """select ResolutionWidth - 1, count(*) from hits
        |group by ResolutionWidth - 1 order by count(*) desc""".stripMargin,
    )(
      one("hits", ints("ResolutionWidth", 5, 5, 8)),
      Vector(line(Cell.Int32(4), Cell.Int64(2L)), line(Cell.Int32(7), Cell.Int64(1L))),
    ),
    ordered(
      "c36",
      "TestSqlPins query 36. AdvEngineID, RegionID, and ResolutionWidth stand in. July URLs.",
      """select URL, count(*) as PageViews from hits
        |where AdvEngineID = 1 and EventDate >= '2013-07-01' and EventDate <= '2013-07-31'
        |and RegionID >= 0 and ResolutionWidth >= 800 and URL <> ''
        |group by URL order by PageViews desc limit 10""".stripMargin,
    )(
      {
        val july = day("2013-07-01")
        val june = day("2013-06-01")
        one(
          "hits",
          strings("URL", "a", "a", "b", "b", "a", "c", ""),
          ints("AdvEngineID", 1, 1, 1, 2, 1, 1, 1),
          ints("EventDate", july, july, july, july, june, july, july),
          ints("RegionID", 0, 0, 0, 0, 0, 0, 0),
          ints("ResolutionWidth", 800, 800, 800, 800, 800, 1, 800),
        )
      },
      Vector(line(Cell.Utf8("a"), Cell.Int64(2L)), line(Cell.Utf8("b"), Cell.Int64(1L))),
    ),
    ordered(
      "c37",
      "TestSqlPins query 37. Same AdvEngineID, RegionID, and ResolutionWidth stand-ins, on Title.",
      """select Title, count(*) as PageViews from hits
        |where AdvEngineID = 1 and EventDate >= '2013-07-01' and EventDate <= '2013-07-31'
        |and RegionID >= 0 and ResolutionWidth >= 800 and Title <> ''
        |group by Title order by PageViews desc limit 10""".stripMargin,
    )(
      {
        val july = day("2013-07-01")
        val june = day("2013-06-01")
        one(
          "hits",
          strings("Title", "a", "a", "b", "b", "a", "c", ""),
          ints("AdvEngineID", 1, 1, 1, 2, 1, 1, 1),
          ints("EventDate", july, july, july, july, june, july, july),
          ints("RegionID", 0, 0, 0, 0, 0, 0, 0),
          ints("ResolutionWidth", 800, 800, 800, 800, 800, 1, 800),
        )
      },
      Vector(line(Cell.Utf8("a"), Cell.Int64(2L)), line(Cell.Utf8("b"), Cell.Int64(1L))),
    ),
    ordered(
      "c38",
      "Title counts in July, limit 10 offset 1. The published offset is larger. Same three stand-ins.",
      """select Title, count(*) as c from hits
        |where EventDate >= '2013-07-01' and EventDate <= '2013-07-31'
        |and AdvEngineID = 1 and RegionID >= 0 and ResolutionWidth >= 800
        |group by Title order by c desc limit 10 offset 1""".stripMargin,
    )(
      {
        val july = day("2013-07-01")
        val june = day("2013-06-01")
        one(
          "hits",
          strings("Title", "a", "a", "b", "c"),
          ints("EventDate", july, july, july, june),
          ints("AdvEngineID", 1, 1, 1, 1),
          ints("RegionID", 0, 0, 0, 0),
          ints("ResolutionWidth", 800, 800, 800, 800),
        )
      },
      Vector(line(Cell.Utf8("b"), Cell.Int64(1L))),
    ),
    ordered(
      "c39",
      "TestSqlCase query 39. One case arm, including a null condition. Five keys stay out.",
      """select id,
        |case when SearchEngineID = 0 and AdvEngineID = 0 then Referer else '' end
        |from hits order by id""".stripMargin,
    )(
      one(
        "hits",
        ints("id", 1, 2, 3),
        optionalInts("SearchEngineID", Array(0, 0, 0), Array(true, true, false)),
        ints("AdvEngineID", 0, 1, 0),
        strings("Referer", "ref", "other", "kept"),
      ),
      Vector(
        line(Cell.Int32(1), Cell.Utf8("ref")),
        line(Cell.Int32(2), Cell.Utf8("")),
        line(Cell.Int32(3), Cell.Null),
      ),
    ),
    ordered(
      "c40",
      "URL stands in for URLHash. Two keys, a date window, and an IN list. Offset is 1.",
      """select URL, EventDate, count(*) as c from hits
        |where EventDate >= '2013-07-01' and EventDate <= '2013-07-31'
        |and URL in ('a', 'b')
        |group by URL, EventDate
        |order by c desc, URL limit 10 offset 1""".stripMargin,
    )(
      {
        val july = day("2013-07-01")
        val june = day("2013-06-01")
        one(
          "hits",
          strings("URL", "a", "a", "b", "c", "a"),
          ints("EventDate", july, july, july, july, june),
        )
      }, {
        val july = day("2013-07-01")
        Vector(line(Cell.Utf8("b"), Cell.Int32(july), Cell.Int64(1L)))
      },
    ),
    ordered(
      "c41",
      "WindowClientWidth and WindowClientHeight. AdvEngineID, RegionID, and ResolutionWidth stand in. Offset is 1.",
      """select WindowClientWidth, WindowClientHeight, count(*) as c from hits
        |where EventDate >= '2013-07-01' and EventDate <= '2013-07-31'
        |and AdvEngineID = 1 and RegionID >= 0 and ResolutionWidth >= 800
        |group by WindowClientWidth, WindowClientHeight
        |order by c desc limit 10 offset 1""".stripMargin,
    )(
      {
        val july = day("2013-07-01")
        val june = day("2013-06-01")
        one(
          "hits",
          ints("WindowClientWidth", 1, 1, 2, 9),
          ints("WindowClientHeight", 3, 3, 4, 9),
          ints("EventDate", july, july, july, june),
          ints("AdvEngineID", 1, 1, 1, 1),
          ints("RegionID", 0, 0, 0, 0),
          ints("ResolutionWidth", 800, 800, 800, 800),
        )
      },
      Vector(line(Cell.Int32(2), Cell.Int32(4), Cell.Int64(1L))),
    ),
    ordered(
      "c42",
      "TestSqlPins query 42. date_trunc minute. Offset is 1; the pin skips 5 and the published offset is 1000. AdvEngineID, RegionID, and ResolutionWidth stand in.",
      """select date_trunc('minute', EventTime) as M, count(*) as PageViews from hits
        |where AdvEngineID = 1 and EventDate >= '2013-07-14' and EventDate <= '2013-07-15'
        |and ResolutionWidth >= 800 and RegionID >= 0
        |group by date_trunc('minute', EventTime)
        |order by date_trunc('minute', EventTime) limit 10 offset 1""".stripMargin,
    )(
      {
        val inside = day("2013-07-14")
        val outside = day("2013-07-01")
        one(
          "hits",
          longs("EventTime", 100L, 130L, 200L, 100L),
          ints("AdvEngineID", 1, 1, 1, 0),
          ints("EventDate", inside, inside, inside, outside),
          ints("ResolutionWidth", 800, 800, 800, 800),
          ints("RegionID", 0, 0, 0, 0),
        )
      }, {
        val kept = Vector(100L, 130L, 200L)
        kept
          .groupBy(epoch => EpochMinute.truncate(epoch))
          .toVector
          .sortBy { case (key, _) => key }
          .drop(1)
          .map { case (key, rows) => line(Cell.Int64(key), Cell.Int64(rows.length.toLong)) }
      },
    ),
  )

  private def tpch: Vector[Entry] = Vector(
    ordered(
      "t1",
      "TpchSlice query 1. One group column, returnflag. The published query also groups by linestatus.",
      """select returnflag, count(*), sum(quantity) from lineitem
        |where shipdate <= date '1998-12-01' - interval '90' day
        |group by returnflag order by returnflag""".stripMargin,
    )(
      {
        val cutoff = DateRule.minusDays(day("1998-12-01"), 90)
        one(
          "lineitem",
          strings("returnflag", "A", "A", "R", "A"),
          ints("quantity", 3, 5, 1, 9),
          ints("shipdate", cutoff, cutoff - 1, cutoff, cutoff + 1),
        )
      },
      Vector(
        line(Cell.Utf8("A"), Cell.Int64(2L), Cell.Int64(8L)),
        line(Cell.Utf8("R"), Cell.Int64(1L), Cell.Int64(1L)),
      ),
    ),
    value(
      "t2",
      "TestSqlConvert correlated min. The region join, the limit, and the offer floor stay out.",
      """select count(*) from supply where cost = (
        |select min(cost) from offer where offer.part = supply.part)""".stripMargin,
    )(
      Map(
        "supply" -> scan(ints("part", 1, 1, 2), longs("cost", 10L, 30L, 4L)),
        "offer" -> scan(ints("part", 1, 1, 2, 2), longs("cost", 10L, 50L, 4L, 9L)),
      ),
      2L,
    ),
    ordered(
      "t3",
      "TpchSlice query 3. Customer, orders, and lineitem. One group column. Three published keys stay out.",
      """select orders.orderkey, count(*), sum(lineitem.price) from customer
        |join orders on customer.custkey = orders.custkey
        |join lineitem on orders.orderkey = lineitem.orderkey
        |where customer.segment = 'BUILDING' and orders.orderdate < date '1995-03-15'
        |group by orders.orderkey order by orders.orderkey""".stripMargin,
    )(
      {
        val before = day("1995-03-14")
        val boundary = day("1995-03-15")
        Map(
          "customer" -> scan(ints("custkey", 1, 2), strings("segment", "BUILDING", "AUTO")),
          "orders" -> scan(
            ints("orderkey", 10, 11, 12),
            ints("custkey", 1, 1, 2),
            ints("orderdate", before, boundary, before),
          ),
          "lineitem" -> scan(ints("orderkey", 10, 11, 12), ints("price", 5, 9, 7)),
        )
      },
      Vector(line(Cell.Int32(10), Cell.Int64(1L), Cell.Int64(5L))),
    ),
    ordered(
      "t4",
      "TpchSlice query 4. Exists of a late line. The window is 1995-07-01 inclusive to 1995-10-01.",
      """select priority, count(*) from orders
        |where orderdate >= date '1995-07-01' and orderdate < date '1995-10-01'
        |and exists (select * from lineitem
        |where lineitem.orderkey = orders.orderkey and commit < receipt)
        |group by priority order by priority""".stripMargin,
    )(
      {
        val july = day("1995-07-01")
        val october = day("1995-10-01")
        Map(
          "orders" -> scan(
            ints("orderkey", 0, 1, 2),
            ints("orderdate", july, july, october),
            ints("priority", 1, 1, 1),
          ),
          "lineitem" -> scan(
            ints("orderkey", 0, 1, 2),
            longs("commit", 1L, 5L, 1L),
            longs("receipt", 2L, 4L, 9L),
          ),
        )
      },
      Vector(line(Cell.Int32(1), Cell.Int64(1L))),
    ),
    ordered(
      "t5",
      "TpchSlice query 5 reduced to nation, customer, and orders. The window is 1994-01-01 inclusive to 1995-01-01.",
      """select nation.name, count(*) as c from nation
        |join customer on nation.nationkey = customer.nationkey
        |join orders on customer.custkey = orders.custkey
        |where orders.orderdate >= date '1994-01-01'
        |and orders.orderdate < date '1995-01-01'
        |group by nation.name order by c desc, nation.name""".stripMargin,
    )(
      {
        val inside = day("1994-06-01")
        val late = day("1994-12-31")
        val france = day("1994-02-01")
        val edge = day("1995-01-01")
        Map(
          "nation" -> scan(ints("nationkey", 1, 2), strings("name", "BRAZIL", "FRANCE")),
          "customer" -> scan(ints("custkey", 10, 11), ints("nationkey", 1, 2)),
          "orders" -> scan(
            ints("custkey", 10, 10, 11, 11),
            ints("orderdate", inside, late, france, edge),
          ),
        )
      },
      Vector(
        line(Cell.Utf8("BRAZIL"), Cell.Int64(2L)),
        line(Cell.Utf8("FRANCE"), Cell.Int64(1L)),
      ),
    ),
    value(
      "t6",
      "TestSqlConvert query 6 shape, on this fold. Between and interval '1' year stay out. Not TpchSlice.revenue.",
      """select sum(price * discount) from lineitem
        |where ship >= 100 and ship < 200 and discount >= 5 and discount <= 7
        |and quantity < 24""".stripMargin,
    )(
      one(
        "lineitem",
        longs("ship", 150L, 160L, 50L),
        longs("discount", 5L, 6L, 5L),
        longs("quantity", 10L, 10L, 10L),
        longs("price", 3L, 4L, 9L),
      ),
      39L,
    ),
    ordered(
      "t7",
      "TestSqlPins year extract. One group column. Two published nation names stay out.",
      """select extract(year from orderdate) as y, count(*) from orders
        |group by extract(year from orderdate) order by y""".stripMargin,
    )(
      one("orders", ints("orderdate", 0, 0, day("2013-07-01"))),
      Vector(line(Cell.Int32(1970), Cell.Int64(2L)), line(Cell.Int32(2013), Cell.Int64(1L))),
    ),
    value(
      "t8",
      "A searched case summed. TestSqlCase covers the case shape. The joins stay out.",
      "select sum(case when nation = 'BRAZIL' then price else 0 end) from lineitem",
    )(
      one(
        "lineitem",
        strings("nation", "BRAZIL", "BRAZIL", "FRANCE"),
        ints("price", 10, 30, 20),
      ),
      40L,
    ),
    ordered(
      "t9",
      "Year and sum of price. The published profit expression and the extra joins stay out.",
      """select extract(year from orderdate) as y, count(*), sum(price) from lineitem
        |group by extract(year from orderdate) order by y""".stripMargin,
    )(
      one(
        "lineitem",
        ints("orderdate", 0, 0, day("2013-07-01")),
        ints("price", 3, 4, 5),
      ),
      Vector(
        line(Cell.Int32(1970), Cell.Int64(2L), Cell.Int64(7L)),
        line(Cell.Int32(2013), Cell.Int64(1L), Cell.Int64(5L)),
      ),
    ),
    block(
      "t10",
      "Three group columns. A group stays one or two columns.",
      "select a, b, c, count(*) from lineitem group by a, b, c",
      "a group needs one or two columns",
    )(one("lineitem", ints("a", 1), ints("b", 2), strings("c", "x"))),
    ordered(
      "t11",
      "TpchSlice query 11. Having sum against a literal. The fraction of a scalar sum stays out.",
      """select part, sum(value) from partsupp group by part
        |having sum(value) > 10 order by part""".stripMargin,
    )(
      one("partsupp", ints("part", 1, 1, 2), ints("value", 6, 6, 3)),
      Vector(line(Cell.Int32(1), Cell.Int64(12L))),
    ),
    ordered(
      "t12",
      "TestSqlCase query 12. Shipmode case sums and an IN list. The join and the date window stay out.",
      """select shipmode,
        |sum(case when priority = '1-URGENT' or priority = '2-HIGH' then 1 else 0 end)
        |as high_line_count,
        |sum(case when priority <> '1-URGENT' and priority <> '2-HIGH' then 1 else 0 end)
        |as low_line_count
        |from lineitem where shipmode in ('MAIL', 'SHIP')
        |group by shipmode order by shipmode""".stripMargin,
    )(
      one(
        "lineitem",
        strings("shipmode", "MAIL", "SHIP", "AIR"),
        strings("priority", "1-URGENT", "3-MEDIUM", "1-URGENT"),
      ),
      Vector(
        line(Cell.Utf8("MAIL"), Cell.Int64(1L), Cell.Int64(0L)),
        line(Cell.Utf8("SHIP"), Cell.Int64(0L), Cell.Int64(1L)),
      ),
    ),
    value(
      "t13",
      "TpchSlice query 13. Left join count. The comment filter and the group by that count stay out.",
      "select count(*) from customer left join orders on customer.custkey = orders.custkey",
    )(
      Map(
        "customer" -> scan(ints("custkey", 1, 2)),
        "orders" -> scan(ints("orderkey", 10), ints("custkey", 1)),
      ),
      2L,
    ),
    value(
      "t14",
      "Equality case and a month from the first. The published promo test is LIKE, which stays LikeExpression.",
      """select sum(case when kind = 1 then price else 0 end) from lineitem
        |where ship >= date '1995-09-01'
        |and ship < date '1995-09-01' + interval '1' month""".stripMargin,
    )(
      {
        val first = day("1995-09-01")
        val middle = day("1995-09-15")
        val next = day("1995-10-01")
        one(
          "lineitem",
          ints("kind", 1, 0, 1),
          ints("price", 10, 20, 30),
          ints("ship", first, middle, next),
        )
      },
      10L,
    ),
    ordered(
      "t15",
      "TpchSlice query 15. An uncorrelated max. The published view stays out.",
      """select suppkey from revenue
        |where total = (select max(total) from revenue)
        |order by suppkey""".stripMargin,
    )(
      one("revenue", ints("suppkey", 1, 2, 3), longs("total", 10L, 40L, 25L)),
      Vector(line(Cell.Int32(2))),
    ),
    ordered(
      "t16",
      "SubquerySlice query 16. NOT IN of one supplier key. Part, brand, NOT LIKE, size IN, and comment LIKE stay out.",
      """select suppkey from supplier
        |where suppkey not in (select suppkey from partsupp)
        |order by suppkey""".stripMargin,
    )(
      Map(
        "supplier" -> scan(ints("suppkey", 1, 2, 3)),
        "partsupp" -> scan(ints("suppkey", 2, 3)),
      ),
      Vector(line(Cell.Int32(1))),
    ),
    ordered(
      "t17",
      "SubquerySlice query 17. quantity below 0.2 times a correlated average. Part, brand, container, and divide-by-7 stay out.",
      """select id from line
        |where quantity < (select 0.2 * avg(hist.quantity) from hist
        |where hist.part = line.part)
        |order by id""".stripMargin,
    )(
      Map(
        "line" -> scan(ints("id", 1, 2), ints("part", 1, 1), ints("quantity", 1, 100)),
        "hist" -> scan(ints("part", 1, 1), ints("quantity", 10, 10)),
      ),
      Vector(line(Cell.Int32(1))),
    ),
    ordered(
      "t18",
      "SubquerySlice query 18. IN of a grouped key with having sum. The extra joins stay out.",
      """select orderkey from orders
        |where orderkey in (select orderkey from lineitem
        |group by orderkey having sum(qty) > 10)
        |order by orderkey""".stripMargin,
    )(
      Map(
        "orders" -> scan(ints("orderkey", 1, 2, 3)),
        "lineitem" -> scan(ints("orderkey", 1, 1, 2, 3), ints("qty", 6, 6, 3, 11)),
      ),
      Vector(line(Cell.Int32(1)), line(Cell.Int32(3))),
    ),
    value(
      "t19",
      "TestSqlCase query 19. One IN-list branch. The part join and the other two OR branches stay out.",
      """select sum(price * (1 - discount)) from lineitem
        |where brand = 'Brand#12'
        |and container in ('SM CASE', 'SM BOX')
        |and quantity >= 1 and quantity <= 11
        |and psize >= 1 and psize <= 5
        |and shipmode in ('AIR', 'AIR REG')
        |and shipinstruct = 'DELIVER IN PERSON'""".stripMargin,
    )(
      one(
        "lineitem",
        longs("price", 10L, 20L, 30L),
        longs("discount", 0L, 0L, 0L),
        strings("brand", "Brand#12", "Brand#12", "Brand#12"),
        strings("container", "SM CASE", "MED BOX", "SM BOX"),
        longs("quantity", 1L, 1L, 5L),
        longs("psize", 1L, 1L, 4L),
        strings("shipmode", "AIR", "AIR", "AIR REG"),
        strings(
          "shipinstruct",
          "DELIVER IN PERSON",
          "DELIVER IN PERSON",
          "DELIVER IN PERSON",
        ),
      ),
      40L,
    ),
    ordered(
      "t20",
      "SubquerySlice query 20. Correlated IN of one supplier key. Nation, nested part IN, the date window, and LIKE stay out.",
      """select suppkey from supplier
        |where suppkey in (select partsupp.suppkey from partsupp
        |where partsupp.suppkey = supplier.suppkey and availqty > 5)
        |order by suppkey""".stripMargin,
    )(
      Map(
        "supplier" -> scan(ints("suppkey", 1, 2, 3)),
        "partsupp" -> scan(ints("suppkey", 1, 2, 3), ints("availqty", 10, 1, 9)),
      ),
      Vector(line(Cell.Int32(1)), line(Cell.Int32(3))),
    ),
    ordered(
      "t21",
      "SubquerySlice query 21. NOT EXISTS of a late line. Nation, status, and the other exists stay out.",
      """select suppkey from supplier
        |where not exists (select * from lineitem
        |where lineitem.suppkey = supplier.suppkey and receipt > commit)
        |order by suppkey""".stripMargin,
    )(
      Map(
        "supplier" -> scan(ints("suppkey", 1, 2, 3)),
        "lineitem" -> scan(
          ints("suppkey", 1, 2),
          longs("commit", 1L, 3L),
          longs("receipt", 2L, 3L),
        ),
      ),
      Vector(line(Cell.Int32(2)), line(Cell.Int32(3))),
    ),
    ordered(
      "t22",
      "Substring of phone plus NOT IN. The published text still needs a derived table (ParenthesedSelect) and an IN list of substring (Function). Correlated avg and group by substring stay out. SubquerySlice query 16 is the NOT IN shape.",
      """select substring(phone from 1 for 2) from customer
        |where id not in (select id from dropped)
        |order by id""".stripMargin,
    )(
      Map(
        "customer" -> scan(
          ints("id", 1, 2, 3, 4),
          WideInput.nullableStrings(
            "phone",
            Array("12345", "", "", "99999"),
            Array(true, true, false, true),
          ),
        ),
        "dropped" -> scan(ints("id", 4)),
      ),
      Vector(line(Cell.Utf8("12")), line(Cell.Utf8("")), line(Cell.Null)),
    ),
  )

  private def blocked(entry: Entry): Boolean = entry.attempt match
    case _: Attempt.Block => true
    case _ => false

  private def check(entry: Entry, saved: ScarletConf): Option[String] =
    try
      entry.attempt match
        case Attempt.Block(sql, tables, operator) =>
          refused(entry.id, sql, tables(), operator)
        case Attempt.Value(sql, tables, expected) =>
          sameValue(entry.id, sql, tables(), expected(), saved)
        case Attempt.Ordered(sql, tables, expected) =>
          sameRows(entry.id, sql, tables(), expected(), saved, bag = false)
        case Attempt.Bag(sql, tables, expected) =>
          sameRows(entry.id, sql, tables(), expected(), saved, bag = true)
    catch
      case failed: IllegalArgumentException => Some(s"${entry.id} ${failed.getMessage}")
      case failed: RuntimeException =>
        Some(s"${entry.id} ${failed.getClass.getSimpleName}: ${failed.getMessage}")

  private def sameValue(
      id: String,
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      expected: Long,
      saved: ScarletConf,
  ): Option[String] =
    val columnar = readValue(id, sql, tables, saved, columnar = true)
    val rows = readValue(id, sql, tables, saved, columnar = false)
    if columnar != expected then Some(s"$id columnar $columnar expected $expected")
    else if rows != expected then Some(s"$id rows $rows expected $expected")
    else None

  private def sameRows(
      id: String,
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      expected: Vector[Vector[Cell]],
      saved: ScarletConf,
      bag: Boolean,
  ): Option[String] =
    val columnar = readRows(id, sql, tables, saved, columnar = true)
    val rows = readRows(id, sql, tables, saved, columnar = false)
    val columnarGap = differ(id, "columnar", columnar, expected, bag)
    val rowGap = differ(id, "rows", rows, expected, bag)
    (columnarGap, rowGap) match
      case (None, None) => None
      case _ => Some(List(columnarGap, rowGap).flatten.mkString("; "))

  private def differ(
      id: String,
      which: String,
      found: Vector[Vector[Cell]],
      expected: Vector[Vector[Cell]],
      bag: Boolean,
  ): Option[String] =
    val matched =
      if bag then Check.same(counted(found), counted(expected)) else Check.same(found, expected)
    if matched then None else Some(s"$id $which ${show(found)} expected ${show(expected)}")

  private def counted(rows: Vector[Vector[Cell]]): Map[String, Int] =
    rows.foldLeft(Map.empty[String, Int]) { (acc, row) =>
      val key = row.map(showCell).mkString("|")
      acc.updated(key, acc.getOrElse(key, 0) + 1)
    }

  private def readValue(
      id: String,
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      saved: ScarletConf,
      columnar: Boolean,
  ): Long =
    ScarletConf.set(saved.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Value(result, plan) =>
        if columnar && ColumnarPlanner.lower(plan).isEmpty then
          throw new IllegalArgumentException(s"$id did not lower")
        result
      case SqlResult.Rows(_) => throw new IllegalArgumentException(s"$id expected a value")

  private def readRows(
      id: String,
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      saved: ScarletConf,
      columnar: Boolean,
  ): Vector[Vector[Cell]] =
    ScarletConf.set(saved.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(found) =>
        if columnar && ColumnarPlanner.lower(found.plan).isEmpty then
          throw new IllegalArgumentException(s"$id did not lower")
        found.collect().toVector.map(_.cells)
      case SqlResult.Value(_, _) => throw new IllegalArgumentException(s"$id expected rows")

  private def refused(
      id: String,
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      operator: String,
  ): Option[String] =
    val thrown =
      try
        val _ = Sql.run(sql, tables)
        None
      catch case failed: IllegalArgumentException => Some(failed.getMessage)
    thrown match
      case None => Some(s"$id ran: $sql")
      case Some(message) if message.contains(operator) => None
      case Some(message) => Some(s"$id expected $operator but $message")

  private def one(name: String, columns: WideInput*): Map[String, DistCollection[WideRow]] =
    Map(name -> scan(columns*))

  private def scan(columns: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(columns.toVector, parts)

  private def ints(name: String, values: Int*): WideInput =
    WideInput.ints(name, values.toArray)

  private def longs(name: String, values: Long*): WideInput =
    WideInput.longs(name, values.toArray)

  private def strings(name: String, values: String*): WideInput =
    WideInput.strings(name, values.toArray)

  private def optionalInts(name: String, values: Array[Int], present: Array[Boolean]): WideInput =
    WideInput.nullableInts(name, values, present)

  private def line(cells: Cell*): Vector[Cell] = cells.toVector

  private def day(text: String): Int = DateRule.parseDay(text) match
    case Some(value) => value
    case None => throw new IllegalArgumentException(text)

  private def show(rows: Vector[Vector[Cell]]): String =
    rows.map(row => row.map(showCell).mkString(",")).mkString(";")

  private def showCell(cell: Cell): String = cell match
    case Cell.Int32(value) => s"i32:$value"
    case Cell.Int64(value) => s"i64:$value"
    case Cell.Float64(value) => s"f64:$value"
    case Cell.Bool(value) => s"bool:$value"
    case Cell.Utf8(value) => s"s:$value"
    case Cell.Float32(value) => s"f32:$value"
    case Cell.Decimal(precision, scale, value) => s"dec:$precision:$scale:$value"
    case Cell.Null => "null"
