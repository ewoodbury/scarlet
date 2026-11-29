package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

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
    try entries.flatMap(entry => PublishedWalkCheck.check(entry, saved)).toList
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
      "UserID, minute of EventTime, and SearchPhrase, then count. Order by the count, limit 10. The group list repeats the extract. The old minute groups were 0 count 1 and 1 count 2.",
      """select UserID, extract(minute from EventTime) as m, SearchPhrase, count(*) from hits
        |group by UserID, extract(minute from EventTime), SearchPhrase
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

  private def tpch: Vector[Entry] = Vector(
    ordered(
      "t1",
      "TpchSlice query 1. returnflag and linestatus. count, sum(quantity), avg(quantity), sum(price), sum(price * (1 - discount)), sum(price * (1 - discount) * (1 + tax)), and avg(price). Price, discount, and tax are longs. Discount is 0 on the kept rows, so the price sums match. The row past the 90-day cutoff stays out. The old rows were A/F count 2 sum 8 avg 4.0, and R/O count 1 sum 1 avg 1.0. The new cells are A/F sum price 40, sum disc 40, sum charge 50, avg price 20.0, and R/O sum price 4, sum disc 4, sum charge 8, avg price 4.0.",
      """select returnflag, linestatus, count(*), sum(quantity), avg(quantity),
        |sum(price), sum(price * (1 - discount)),
        |sum(price * (1 - discount) * (1 + tax)), avg(price) from lineitem
        |where shipdate <= date '1998-12-01' - interval '90' day
        |group by returnflag, linestatus order by returnflag, linestatus""".stripMargin,
    )(
      {
        val cutoff = DateRule.minusDays(day("1998-12-01"), 90)
        one(
          "lineitem",
          strings("returnflag", "A", "A", "R", "A"),
          strings("linestatus", "F", "F", "O", "F"),
          ints("quantity", 3, 5, 1, 9),
          longs("price", 10L, 30L, 4L, 100L),
          longs("discount", 0L, 0L, 0L, 5L),
          longs("tax", 1L, 0L, 1L, 9L),
          ints("shipdate", cutoff, cutoff - 1, cutoff, cutoff + 1),
        )
      },
      Vector(
        line(
          Cell.Utf8("A"),
          Cell.Utf8("F"),
          Cell.Int64(2L),
          Cell.Int64(8L),
          Cell.Float64(4.0),
          Cell.Int64(40L),
          Cell.Int64(40L),
          Cell.Int64(50L),
          Cell.Float64(20.0),
        ),
        line(
          Cell.Utf8("R"),
          Cell.Utf8("O"),
          Cell.Int64(1L),
          Cell.Int64(1L),
          Cell.Float64(1.0),
          Cell.Int64(4L),
          Cell.Int64(4L),
          Cell.Int64(8L),
          Cell.Float64(4.0),
        ),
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
      "TpchSlice query 3. orderkey, orderdate, and shippriority. shipdate is after 1995-03-15. sum of price * (1 - discount), ordered by that sum descending, then orders.orderdate, limit 10. The sums differ, so the date does not change the order. The old rows were order 13 count 2 sum 6, then order 10 count 1 sum 5.",
      """select orders.orderkey, orders.orderdate, orders.shippriority, count(*),
        |sum(lineitem.price * (1 - lineitem.discount)) from customer
        |join orders on customer.custkey = orders.custkey
        |join lineitem on orders.orderkey = lineitem.orderkey
        |where customer.segment = 'BUILDING' and orders.orderdate < date '1995-03-15'
        |and lineitem.shipdate > date '1995-03-15'
        |group by orders.orderkey, orders.orderdate, orders.shippriority
        |order by sum(lineitem.price * (1 - lineitem.discount)) desc, orders.orderdate
        |limit 10""".stripMargin,
    )(
      {
        val before = day("1995-03-14")
        val boundary = day("1995-03-15")
        val after = day("1995-03-16")
        Map(
          "customer" -> scan(ints("custkey", 1, 2), strings("segment", "BUILDING", "AUTO")),
          "orders" -> scan(
            ints("orderkey", 10, 11, 12, 13),
            ints("custkey", 1, 1, 2, 1),
            ints("orderdate", before, boundary, before, before),
            ints("shippriority", 0, 0, 1, 1),
          ),
          "lineitem" -> scan(
            ints("orderkey", 10, 10, 11, 12, 13, 13),
            ints("price", 5, 7, 9, 8, 4, 6),
            longs("discount", 0L, 0L, 0L, 0L, 1L, 0L),
            ints("shipdate", after, boundary, after, after, after, after),
          ),
        )
      },
      Vector(
        line(
          Cell.Int32(13),
          Cell.Int32(day("1995-03-14")),
          Cell.Int32(1),
          Cell.Int64(2L),
          Cell.Int64(6L),
        ),
        line(
          Cell.Int32(10),
          Cell.Int32(day("1995-03-14")),
          Cell.Int32(0),
          Cell.Int64(1L),
          Cell.Int64(5L),
        ),
      ),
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
    bag(
      "t10",
      "Three group columns.",
      "select a, b, c, count(*) from lineitem group by a, b, c",
    )(
      one(
        "lineitem",
        ints("a", 1, 1, 2),
        ints("b", 2, 2, 3),
        strings("c", "x", "x", "y"),
      ),
      Vector(
        line(Cell.Int32(1), Cell.Int32(2), Cell.Utf8("x"), Cell.Int64(2L)),
        line(Cell.Int32(2), Cell.Int32(3), Cell.Utf8("y"), Cell.Int64(1L)),
      ),
    ),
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
      "Join of orders and lineitem, shipmode IN list, and a year from 1994-01-01. Commit before receipt and ship before commit stay out.",
      """select shipmode,
        |sum(case when priority = '1-URGENT' or priority = '2-HIGH' then 1 else 0 end)
        |as high_line_count,
        |sum(case when priority <> '1-URGENT' and priority <> '2-HIGH' then 1 else 0 end)
        |as low_line_count
        |from orders join lineitem on orders.orderkey = lineitem.orderkey
        |where shipmode in ('MAIL', 'SHIP')
        |and receiptdate >= date '1994-01-01'
        |and receiptdate < date '1994-01-01' + interval '1' year
        |group by shipmode order by shipmode""".stripMargin,
    )(
      {
        val inside = day("1994-06-01")
        val outside = day("1995-01-01")
        Map(
          "orders" -> scan(
            ints("orderkey", 1, 2, 3, 4),
            strings("priority", "1-URGENT", "3-MEDIUM", "1-URGENT", "1-URGENT"),
          ),
          "lineitem" -> scan(
            ints("orderkey", 1, 2, 3, 4),
            strings("shipmode", "MAIL", "SHIP", "AIR", "MAIL"),
            ints("receiptdate", inside, inside, inside, outside),
          ),
        )
      },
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
      "Part join, promo LIKE, and a month from 1995-09-01. The 100.00 ratio stays out. The old price sum was 10.",
      """select sum(case when kind like 'PROMO%' then price * (1 - discount) else 0 end)
        |from lineitem join part on lineitem.partkey = part.partkey
        |where ship >= date '1995-09-01'
        |and ship < date '1995-09-01' + interval '1' month""".stripMargin,
    )(
      {
        val first = day("1995-09-01")
        val middle = day("1995-09-15")
        val next = day("1995-10-01")
        Map(
          "lineitem" -> scan(
            ints("partkey", 1, 2, 1, 9),
            ints("price", 10, 20, 30, 40),
            ints("discount", 0, 0, 0, 0),
            ints("ship", first, middle, next, middle),
          ),
          "part" -> scan(ints("partkey", 1, 2), strings("kind", "PROMO", "BRASS")),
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
      "NOT IN of one supplier key and comment NOT LIKE. Part join, brand, size IN, and grouped count(distinct) stay out.",
      """select suppkey from supplier
        |where comment not like '%Customer%Complaints%'
        |and suppkey not in (select suppkey from partsupp)
        |order by suppkey""".stripMargin,
    )(
      Map(
        "supplier" -> scan(
          ints("suppkey", 1, 2, 3),
          strings("comment", "ready", "ready", "Customer Complaints"),
        ),
        "partsupp" -> scan(ints("suppkey", 2)),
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
      "Three OR branches of one IN and compare shape. The part join stays out. The one-branch sum was 40.",
      """select sum(price * (1 - discount)) from lineitem
        |where (brand = 'Brand#12'
        |and container in ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
        |and quantity >= 1 and quantity <= 11
        |and psize >= 1 and psize <= 5
        |and shipmode in ('AIR', 'AIR REG')
        |and shipinstruct = 'DELIVER IN PERSON')
        |or (brand = 'Brand#23'
        |and container in ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
        |and quantity >= 10 and quantity <= 20
        |and psize >= 1 and psize <= 10
        |and shipmode in ('AIR', 'AIR REG')
        |and shipinstruct = 'DELIVER IN PERSON')
        |or (brand = 'Brand#34'
        |and container in ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
        |and quantity >= 20 and quantity <= 30
        |and psize >= 1 and psize <= 15
        |and shipmode in ('AIR', 'AIR REG')
        |and shipinstruct = 'DELIVER IN PERSON')""".stripMargin,
    )(
      one(
        "lineitem",
        longs("price", 10L, 20L, 30L, 7L, 9L),
        longs("discount", 0L, 0L, 0L, 0L, 0L),
        strings("brand", "Brand#12", "Brand#12", "Brand#12", "Brand#23", "Brand#34"),
        strings("container", "SM CASE", "MED BOX", "SM BOX", "MED BAG", "LG CASE"),
        longs("quantity", 1L, 1L, 5L, 10L, 20L),
        longs("psize", 1L, 1L, 4L, 1L, 15L),
        strings("shipmode", "AIR", "AIR", "AIR REG", "AIR", "AIR REG"),
        strings(
          "shipinstruct",
          "DELIVER IN PERSON",
          "DELIVER IN PERSON",
          "DELIVER IN PERSON",
          "DELIVER IN PERSON",
          "DELIVER IN PERSON",
        ),
      ),
      56L,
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

  private[execution] def one(
      name: String,
      columns: WideInput*,
  ): Map[String, DistCollection[WideRow]] =
    Map(name -> scan(columns*))

  private def scan(columns: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(columns.toVector, parts)

  private[execution] def ints(name: String, values: Int*): WideInput =
    WideInput.ints(name, values.toArray)

  private[execution] def longs(name: String, values: Long*): WideInput =
    WideInput.longs(name, values.toArray)

  private[execution] def strings(name: String, values: String*): WideInput =
    WideInput.strings(name, values.toArray)

  private def optionalInts(name: String, values: Array[Int], present: Array[Boolean]): WideInput =
    WideInput.nullableInts(name, values, present)

  private[execution] def line(cells: Cell*): Vector[Cell] = cells.toVector

  private[execution] def day(text: String): Int = DateRule.parseDay(text) match
    case Some(value) => value
    case None => throw new IllegalArgumentException(text)
