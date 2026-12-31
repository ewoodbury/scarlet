package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * The 43 published ClickBench statements, on one generated hits row.
 *
 * HAVING and OFFSET may return nothing. A throw, or a columnar result that disagrees with the row
 * path, is a failure. The count statements return the long 1.
 */
class TestClickStatements extends AnyFlatSpec with Matchers with SqlBatch:

  "published clickbench" should "run each statement on one hits row" in {
    val statements = queries
    val tables = Map("hits" -> hits)
    statements.size shouldBe 43
    val count = statements.lift(0).getOrElse(fail("missing count"))
    val filtered = statements.lift(1).getOrElse(fail("missing filtered count"))
    show(run(count, columnar = true, tables)) shouldBe "1"
    show(run(count, columnar = false, tables)) shouldBe "1"
    show(run(filtered, columnar = true, tables)) shouldBe "1"
    show(run(filtered, columnar = false, tables)) shouldBe "1"
    val found = statements.zipWithIndex.flatMap { (sql, index) =>
      differ(index, sql, tables)
    }
    if found.nonEmpty then fail(found.mkString("\n"))
  }

  private def queries: Vector[String] =
    beforeWidths ++ Vector(widths) ++ afterWidths

  private def beforeWidths: Vector[String] = Vector(
    "SELECT COUNT(*) FROM hits",
    "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0",
    q(
      "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits",
    ),
    "SELECT AVG(UserID) FROM hits",
    "SELECT COUNT(DISTINCT UserID) FROM hits",
    "SELECT COUNT(DISTINCT SearchPhrase) FROM hits",
    "SELECT MIN(EventDate), MAX(EventDate) FROM hits",
    q(
      "SELECT AdvEngineID, COUNT(*) FROM hits WHERE AdvEngineID <> 0",
      "GROUP BY AdvEngineID ORDER BY COUNT(*) DESC",
    ),
    q(
      "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits",
      "GROUP BY RegionID ORDER BY u DESC LIMIT 10",
    ),
    q(
      "SELECT RegionID, SUM(AdvEngineID), COUNT(*) AS c, AVG(ResolutionWidth),",
      "COUNT(DISTINCT UserID) FROM hits GROUP BY RegionID",
      "ORDER BY c DESC LIMIT 10",
    ),
    q(
      "SELECT MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM hits",
      "WHERE MobilePhoneModel <> ''",
      "GROUP BY MobilePhoneModel ORDER BY u DESC LIMIT 10",
    ),
    q(
      "SELECT MobilePhone, MobilePhoneModel, COUNT(DISTINCT UserID) AS u",
      "FROM hits WHERE MobilePhoneModel <> ''",
      "GROUP BY MobilePhone, MobilePhoneModel ORDER BY u DESC LIMIT 10",
    ),
    q(
      "SELECT SearchPhrase, COUNT(*) AS c FROM hits WHERE SearchPhrase <> ''",
      "GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
    ),
    q(
      "SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits",
      "WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10",
    ),
    q(
      "SELECT SearchEngineID, SearchPhrase, COUNT(*) AS c FROM hits",
      "WHERE SearchPhrase <> ''",
      "GROUP BY SearchEngineID, SearchPhrase ORDER BY c DESC LIMIT 10",
    ),
    q(
      "SELECT UserID, COUNT(*) FROM hits",
      "GROUP BY UserID ORDER BY COUNT(*) DESC LIMIT 10",
    ),
    q(
      "SELECT UserID, SearchPhrase, COUNT(*) FROM hits",
      "GROUP BY UserID, SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10",
    ),
    q(
      "SELECT UserID, SearchPhrase, COUNT(*) FROM hits",
      "GROUP BY UserID, SearchPhrase LIMIT 10",
    ),
    q(
      "SELECT UserID, extract(minute FROM EventTime) AS m, SearchPhrase, COUNT(*)",
      "FROM hits GROUP BY UserID, m, SearchPhrase",
      "ORDER BY COUNT(*) DESC LIMIT 10",
    ),
    "SELECT UserID FROM hits WHERE UserID = 435090932899640449",
    "SELECT COUNT(*) FROM hits WHERE URL LIKE '%google%'",
    q(
      "SELECT SearchPhrase, MIN(URL), COUNT(*) AS c FROM hits",
      "WHERE URL LIKE '%google%' AND SearchPhrase <> ''",
      "GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
    ),
    q(
      "SELECT SearchPhrase, MIN(URL), MIN(Title), COUNT(*) AS c,",
      "COUNT(DISTINCT UserID) FROM hits",
      "WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%'",
      "AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
    ),
    "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10",
    q(
      "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> ''",
      "ORDER BY EventTime LIMIT 10",
    ),
    q(
      "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> ''",
      "ORDER BY SearchPhrase LIMIT 10",
    ),
    q(
      "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> ''",
      "ORDER BY EventTime, SearchPhrase LIMIT 10",
    ),
    q(
      "SELECT CounterID, AVG(length(URL)) AS l, COUNT(*) AS c FROM hits",
      "WHERE URL <> '' GROUP BY CounterID HAVING COUNT(*) > 100000",
      "ORDER BY l DESC LIMIT 25",
    ),
    q(
      "SELECT REGEXP_REPLACE(Referer,",
      "'^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS k,",
      "AVG(length(Referer)) AS l, COUNT(*) AS c, MIN(Referer)",
      "FROM hits WHERE Referer <> ''",
      "GROUP BY k HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25",
    ),
  )

  private def afterWidths: Vector[String] = Vector(
    q(
      "SELECT SearchEngineID, ClientIP, COUNT(*) AS c, SUM(IsRefresh),",
      "AVG(ResolutionWidth) FROM hits WHERE SearchPhrase <> ''",
      "GROUP BY SearchEngineID, ClientIP ORDER BY c DESC LIMIT 10",
    ),
    q(
      "SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth)",
      "FROM hits WHERE SearchPhrase <> ''",
      "GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10",
    ),
    q(
      "SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth)",
      "FROM hits GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10",
    ),
    "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC LIMIT 10",
    "SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, URL ORDER BY c DESC LIMIT 10",
    q(
      "SELECT ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3, COUNT(*) AS c",
      "FROM hits GROUP BY ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3",
      "ORDER BY c DESC LIMIT 10",
    ),
    q(
      "SELECT URL, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62",
      "AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31'",
      "AND DontCountHits = 0 AND IsRefresh = 0 AND URL <> ''",
      "GROUP BY URL ORDER BY PageViews DESC LIMIT 10",
    ),
    q(
      "SELECT Title, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62",
      "AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31'",
      "AND DontCountHits = 0 AND IsRefresh = 0 AND Title <> ''",
      "GROUP BY Title ORDER BY PageViews DESC LIMIT 10",
    ),
    q(
      "SELECT URL, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62",
      "AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31'",
      "AND IsRefresh = 0 AND IsLink <> 0 AND IsDownload = 0",
      "GROUP BY URL ORDER BY PageViews DESC LIMIT 10 OFFSET 1000",
    ),
    q(
      "SELECT TraficSourceID, SearchEngineID, AdvEngineID,",
      "CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0)",
      "THEN Referer ELSE '' END AS Src, URL AS Dst, COUNT(*) AS PageViews",
      "FROM hits WHERE CounterID = 62",
      "AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31'",
      "AND IsRefresh = 0",
      "GROUP BY TraficSourceID, SearchEngineID, AdvEngineID, Src, Dst",
      "ORDER BY PageViews DESC LIMIT 10 OFFSET 1000",
    ),
    q(
      "SELECT URLHash, EventDate, COUNT(*) AS PageViews FROM hits",
      "WHERE CounterID = 62 AND EventDate >= '2013-07-01'",
      "AND EventDate <= '2013-07-31' AND IsRefresh = 0",
      "AND TraficSourceID IN (-1, 6)",
      "AND RefererHash = 3594120000172545465",
      "GROUP BY URLHash, EventDate",
      "ORDER BY PageViews DESC LIMIT 10 OFFSET 100",
    ),
    q(
      "SELECT WindowClientWidth, WindowClientHeight, COUNT(*) AS PageViews",
      "FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01'",
      "AND EventDate <= '2013-07-31' AND IsRefresh = 0 AND DontCountHits = 0",
      "AND URLHash = 2868770270353813622",
      "GROUP BY WindowClientWidth, WindowClientHeight",
      "ORDER BY PageViews DESC LIMIT 10 OFFSET 10000",
    ),
    q(
      "SELECT DATE_TRUNC('minute', EventTime) AS M, COUNT(*) AS PageViews",
      "FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-14'",
      "AND EventDate <= '2013-07-15' AND IsRefresh = 0 AND DontCountHits = 0",
      "GROUP BY DATE_TRUNC('minute', EventTime)",
      "ORDER BY DATE_TRUNC('minute', EventTime) LIMIT 10 OFFSET 1000",
    ),
  )

  /** Official query 29: ninety sums of the width plus a constant. */
  private def widths: String =
    val sums = (0 until 90).map(n => s"SUM(ResolutionWidth + $n)").mkString(", ")
    s"SELECT $sums FROM hits"

  private def q(parts: String*): String = parts.mkString(" ")

  private def hits: Dataset[Row] =
    val day = dayOf("2013-07-14")
    val epoch = day.toLong * 86400L
    val inputs = HitsLoad.fields.map { field =>
      field.kind match
        case LoadKind.Day => WideInput.ints(field.name, Array(day))
        case LoadKind.Epoch => WideInput.longs(field.name, Array(epoch))
        case LoadKind.Utf8 => WideInput.strings(field.name, Array(textOf(field.name)))
        case LoadKind.Int64 => WideInput.longs(field.name, Array(longOf(field.name)))
    }
    DatasetPlans.ofColumns(inputs, 1)

  private def longOf(name: String): Long =
    val pinned = Map(
      "UserID" -> 435090932899640449L,
      "RefererHash" -> 3594120000172545465L,
      "URLHash" -> 2868770270353813622L,
      "CounterID" -> 62L,
      "AdvEngineID" -> 1L,
      "SearchEngineID" -> 2L,
      "ClientIP" -> 10L,
      "WatchID" -> 7L,
      "ResolutionWidth" -> 3L,
      "TraficSourceID" -> 6L,
      "DontCountHits" -> 0L,
      "IsRefresh" -> 0L,
      "IsDownload" -> 0L,
      "IsLink" -> 1L,
    )
    pinned.getOrElse(name, 1L)

  private def textOf(name: String): String =
    if name.equalsIgnoreCase("SearchPhrase") then "needle"
    else if name.equalsIgnoreCase("MobilePhoneModel") then "phone"
    else if web(name) then "https://www.google.com/a"
    else "x"

  private def web(name: String): Boolean =
    name.equalsIgnoreCase("URL") ||
      name.equalsIgnoreCase("Title") ||
      name.equalsIgnoreCase("Referer")

  private def dayOf(text: String): Int = DateRule.parseDay(text) match
    case Some(value) => value
    case None => fail(s"day $text")

  private def differ(
      index: Int,
      sql: String,
      tables: Map[String, Dataset[Row]],
  ): Option[String] =
    try
      val columnar = show(run(sql, columnar = true, tables))
      val plain = show(run(sql, columnar = false, tables))
      if columnar.compareTo(plain) == 0 then None
      else Some(s"$index columnar and row differ")
    catch
      case error: Exception =>
        Some(s"$index ${error.getClass.getSimpleName}: ${String.valueOf(error.getMessage)}")

  private def show(result: QueryResult): String = result match
    case QueryResult.Value(Some(value), _) => value.toString
    case QueryResult.Value(None, _) => fail("expected a scalar value")
    case QueryResult.Rows(rows) =>
      rows
        .collect()
        .map { row =>
          row.cells.map(cellText).mkString(",")
        }
        .mkString("\n")

  private def cellText(cell: Cell): String = cell match
    case Cell.Int32(value) => value.toString
    case Cell.Int64(value) => value.toString
    case Cell.Float64(value) => value.toString
    case Cell.Bool(value) => value.toString
    case Cell.Utf8(value) => value
    case Cell.Float32(value) => value.toString
    case Cell.Decimal(_, _, value) => value.toString
    case Cell.WideDecimal(_, _, value) => value.toString
    case Cell.Null => "null"
    case Cell.Date(_) => throw new IllegalArgumentException("Date is not supported")
    case Cell.Timestamp(_) => throw new IllegalArgumentException("Timestamp is not supported")
    case Cell.Time(_) => throw new IllegalArgumentException("Time is not supported")
    case Cell.Binary(_) => throw new IllegalArgumentException("Binary is not supported")
    case Cell.Uuid(_, _) => throw new IllegalArgumentException("Uuid is not supported")
    case Cell.Struct(_) | Cell.List(_) | Cell.Map(_) =>
      throw new IllegalArgumentException(s"$cell is not supported")

  private def run(
      sql: String,
      columnar: Boolean,
      tables: Map[String, Dataset[Row]],
  ): QueryResult =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables)
