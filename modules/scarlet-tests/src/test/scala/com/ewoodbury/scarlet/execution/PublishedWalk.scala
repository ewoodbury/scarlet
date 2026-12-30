package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{
  DateRule,
  EngineConfig,
  EpochMinute,
  HostText,
  WideInput,
}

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
        tables: () => Map[String, Dataset[Row]],
        expected: () => Long,
    )
    case Ordered(
        sql: String,
        tables: () => Map[String, Dataset[Row]],
        expected: () => Vector[Vector[Cell]],
    )
    case Bag(
        sql: String,
        tables: () => Map[String, Dataset[Row]],
        expected: () => Vector[Vector[Cell]],
    )
    case Block(
        sql: String,
        tables: () => Map[String, Dataset[Row]],
        operator: String,
    )

  def entries: Vector[Entry] = click ++ PublishedWalkTpch.tpch

  def ran: Int = entries.count(entry => !blocked(entry))

  def failures(): List[String] =
    val saved = EngineConfig.get
    try entries.flatMap(entry => PublishedWalkCheck.check(entry, saved)).toList
    finally EngineConfig.set(saved)

  private val parts: Int = 1

  private[execution] def value(id: String, note: String, sql: String)(
      tables: => Map[String, Dataset[Row]],
      expected: => Long,
  ): Entry = Entry(id, note, Attempt.Value(sql, () => tables, () => expected))

  private[execution] def ordered(id: String, note: String, sql: String)(
      tables: => Map[String, Dataset[Row]],
      expected: => Vector[Vector[Cell]],
  ): Entry = Entry(id, note, Attempt.Ordered(sql, () => tables, () => expected))

  private[execution] def bag(id: String, note: String, sql: String)(
      tables: => Map[String, Dataset[Row]],
      expected: => Vector[Vector[Cell]],
  ): Entry = Entry(id, note, Attempt.Bag(sql, () => tables, () => expected))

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
    ordered(
      "c2",
      "Ungrouped sum, count, and avg. One global group.",
      "select sum(AdvEngineID), count(*), avg(ResolutionWidth) from hits",
    )(
      one("hits", ints("AdvEngineID", 1, 3), ints("ResolutionWidth", 2, 4)),
      Vector(line(Cell.Int64(4L), Cell.Int64(2L), Cell.Float64(3.0))),
    ),
    ordered(
      "c3",
      "Ungrouped avg. One Float64.",
      "select avg(UserID) from hits",
    )(one("hits", longs("UserID", 1L, 3L)), Vector(line(Cell.Float64(2.0)))),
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
    ordered(
      "c6",
      "Ungrouped min and max of EventDate.",
      "select min(EventDate), max(EventDate) from hits",
    )(
      one("hits", ints("EventDate", 1, 4, 2)),
      Vector(line(Cell.Int32(1), Cell.Int32(4))),
    ),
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
      "UserID, minute of EventTime, and SearchPhrase, then count. Order by the count, limit 10. The group list names the alias m. The old minute groups were 0 count 1 and 1 count 2.",
      """select UserID, extract(minute from EventTime) as m, SearchPhrase, count(*) from hits
        |group by UserID, m, SearchPhrase
        |order by count(*) desc limit 10""".stripMargin,
    )(PublishedWalkFold.minuteTables(), PublishedWalkFold.minuteFold()),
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
    ordered(
      "c23",
      "Select star, then order by EventTime. One star projects every column.",
      "select * from hits where URL like '%google%' order by EventTime limit 10",
    )(
      one(
        "hits",
        strings("URL", "zgoogle", "other", "xgoogle"),
        longs("EventTime", 2L, 3L, 1L),
      ),
      Vector(
        line(Cell.Utf8("xgoogle"), Cell.Int64(1L)),
        line(Cell.Utf8("zgoogle"), Cell.Int64(2L)),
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
      "TestSqlPins query 27. Group CounterID. The having threshold is 1. The published threshold is count(*) > 100000.",
      """select CounterID, avg(length(URL)) as l, count(*) as c from hits
        |where URL <> '' group by CounterID
        |having count(*) > 1 order by l desc""".stripMargin,
    )(
      one(
        "hits",
        ints("CounterID", 1, 1, 2, 1),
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
    bag(
      "c34",
      "Group by select ordinal 1, the constant, and URL.",
      "select 1, URL, count(*) as c from hits group by 1, URL",
    )(
      one("hits", strings("URL", "b", "a", "a")),
      Vector(
        line(Cell.Int32(1), Cell.Utf8("a"), Cell.Int64(2L)),
        line(Cell.Int32(1), Cell.Utf8("b"), Cell.Int64(1L)),
      ),
    ),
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
      "TestSqlPins query 36. CounterID 62, DontCountHits 0, and IsRefresh 0. July URLs.",
      """select URL, count(*) as PageViews from hits
        |where CounterID = 62 and EventDate >= '2013-07-01' and EventDate <= '2013-07-31'
        |and DontCountHits = 0 and IsRefresh = 0 and URL <> ''
        |group by URL order by PageViews desc limit 10""".stripMargin,
    )(
      {
        val july = day("2013-07-01")
        val june = day("2013-06-01")
        one(
          "hits",
          strings("URL", "a", "a", "b", "b", "a", "c", "", "d"),
          ints("CounterID", 62, 62, 62, 1, 62, 62, 62, 62),
          ints("EventDate", july, july, july, july, june, july, july, july),
          ints("DontCountHits", 0, 0, 0, 0, 0, 0, 0, 1),
          ints("IsRefresh", 0, 0, 0, 0, 0, 1, 0, 0),
        )
      },
      Vector(line(Cell.Utf8("a"), Cell.Int64(2L)), line(Cell.Utf8("b"), Cell.Int64(1L))),
    ),
    ordered(
      "c37",
      "TestSqlPins query 37. CounterID 62, DontCountHits 0, and IsRefresh 0, on Title.",
      """select Title, count(*) as PageViews from hits
        |where CounterID = 62 and EventDate >= '2013-07-01' and EventDate <= '2013-07-31'
        |and DontCountHits = 0 and IsRefresh = 0 and Title <> ''
        |group by Title order by PageViews desc limit 10""".stripMargin,
    )(
      {
        val july = day("2013-07-01")
        val june = day("2013-06-01")
        one(
          "hits",
          strings("Title", "a", "a", "b", "b", "a", "c", "", "d"),
          ints("CounterID", 62, 62, 62, 1, 62, 62, 62, 62),
          ints("EventDate", july, july, july, july, june, july, july, july),
          ints("DontCountHits", 0, 0, 0, 0, 0, 0, 0, 1),
          ints("IsRefresh", 0, 0, 0, 0, 0, 1, 0, 0),
        )
      },
      Vector(line(Cell.Utf8("a"), Cell.Int64(2L)), line(Cell.Utf8("b"), Cell.Int64(1L))),
    ),
    ordered(
      "c38",
      "Title counts in July, limit 10 offset 1. The published offset is 1000. CounterID is 62 when index % 8 is 1, DontCountHits is 0 on an odd index, and IsRefresh is 0 unless index % 4 is 0.",
      """select Title, count(*) as c from hits
        |where EventDate >= '2013-07-01' and EventDate <= '2013-07-31'
        |and CounterID = 62 and DontCountHits = 0 and IsRefresh = 0
        |group by Title order by c desc limit 10 offset 1""".stripMargin,
    )(PublishedWalkFold.titleTables(), PublishedWalkFold.titleFold()),
    ordered(
      "c39",
      "TestSqlCase query 39. An unknown condition takes the else arm. A null chosen arm stays null.",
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
        line(Cell.Int32(3), Cell.Utf8("")),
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
      "WindowClientWidth and WindowClientHeight. Offset is 1. The published offset is 10000. Same CounterID, DontCountHits, and IsRefresh rules as c38.",
      """select WindowClientWidth, WindowClientHeight, count(*) as c from hits
        |where EventDate >= '2013-07-01' and EventDate <= '2013-07-31'
        |and CounterID = 62 and DontCountHits = 0 and IsRefresh = 0
        |group by WindowClientWidth, WindowClientHeight
        |order by c desc limit 10 offset 1""".stripMargin,
    )(PublishedWalkFold.windowTables(), PublishedWalkFold.windowFold()),
    ordered(
      "c42",
      "TestSqlPins query 42. date_trunc minute. Offset is 1. The pin skips 5. The published offset is 1000. CounterID 62, IsRefresh 0, and DontCountHits 0.",
      """select date_trunc('minute', EventTime) as M, count(*) as PageViews from hits
        |where CounterID = 62 and EventDate >= '2013-07-14' and EventDate <= '2013-07-15'
        |and IsRefresh = 0 and DontCountHits = 0
        |group by date_trunc('minute', EventTime)
        |order by date_trunc('minute', EventTime) limit 10 offset 1""".stripMargin,
    )(
      {
        val inside = day("2013-07-14")
        val outside = day("2013-07-01")
        one(
          "hits",
          longs("EventTime", 100L, 130L, 200L, 100L, 160L, 190L),
          ints("CounterID", 62, 62, 62, 0, 62, 62),
          ints("EventDate", inside, inside, inside, outside, inside, inside),
          ints("IsRefresh", 0, 0, 0, 0, 1, 0),
          ints("DontCountHits", 0, 0, 0, 0, 0, 1),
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

  private def blocked(entry: Entry): Boolean = entry.attempt match
    case _: Attempt.Block => true
    case _ => false

  private[execution] def one(
      name: String,
      columns: WideInput*,
  ): Map[String, Dataset[Row]] =
    Map(name -> scan(columns*))

  private[execution] def scan(columns: WideInput*): Dataset[Row] =
    DatasetPlans.ofColumns(columns.toVector, parts)

  private[execution] def ints(name: String, values: Int*): WideInput =
    WideInput.ints(name, values.toArray)

  private[execution] def longs(name: String, values: Long*): WideInput =
    WideInput.longs(name, values.toArray)

  private[execution] def strings(name: String, values: String*): WideInput =
    WideInput.strings(name, values.toArray)

  private[execution] def optionalInts(
      name: String,
      values: Array[Int],
      present: Array[Boolean],
  ): WideInput =
    WideInput.nullableInts(name, values, present)

  private[execution] def line(cells: Cell*): Vector[Cell] = cells.toVector

  private[execution] def day(text: String): Int = DateRule.parseDay(text) match
    case Some(value) => value
    case None => throw new IllegalArgumentException(text)
