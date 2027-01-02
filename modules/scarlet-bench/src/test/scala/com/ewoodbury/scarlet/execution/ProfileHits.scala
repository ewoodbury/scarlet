package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/** Generated ClickBench `hits` schema and select expressions for the profile fixture. */
private[execution] object ProfileHits:

  def schema: Vector[ColumnField] =
    HitsLoad.fields.map { field =>
      val kind = field.kind match
        case LoadKind.Int64 => ColumnKind.Int64
        case LoadKind.Epoch => ColumnKind.Timestamp
        case LoadKind.Day => ColumnKind.Date
        case LoadKind.Utf8 => ColumnKind.Utf8
      ColumnField(field.name, kind)
    }

  def select(rows: Int): String =
    val columns = HitsLoad.fields.map { field =>
      val expr = field.kind match
        case LoadKind.Int64 => s"CAST(${longExpr(field.name)} AS BIGINT)"
        case LoadKind.Epoch => s"CAST($epochExpr AS TIMESTAMP)"
        case LoadKind.Day => s"CAST($dayExpr AS DATE)"
        case LoadKind.Utf8 => s"CAST(${textExpr(field.name)} AS VARCHAR)"
      s"$expr AS \"${field.name.replace("\"", "\"\"")}\""
    }
    s"SELECT ${columns.mkString(", ")} FROM range($rows) AS hits_rows(row_nr)"

  private def dayExpr: String = "DATE '2013-07-01' + CAST(row_nr % 31 AS INTEGER)"

  private def epochExpr: String =
    "TIMESTAMP '2013-07-14 00:00:00' + CAST(row_nr % 86400 AS INTEGER) * INTERVAL 1 SECOND"

  private def longExpr(name: String): String = name match
    case "UserID" => "CASE WHEN row_nr % 1000 = 0 THEN 435090932899640449 ELSE row_nr END"
    case "AdvEngineID" => "row_nr % 8"
    case "ResolutionWidth" => "800 + (row_nr % 200)"
    case "CounterID" => "CASE WHEN row_nr % 5 = 0 THEN 62 ELSE row_nr % 100 END"
    case "SearchEngineID" => "row_nr % 5"
    case "ClientIP" => "row_nr % 10000"
    case "WatchID" => "row_nr"
    case "RefererHash" =>
      "CASE WHEN row_nr % 50 = 0 THEN 3594120000172545465 ELSE row_nr END"
    case "URLHash" =>
      "CASE WHEN row_nr % 40 = 0 THEN 2868770270353813622 ELSE row_nr END"
    case "TraficSourceID" => "CASE WHEN row_nr % 7 = 0 THEN 6 ELSE -1 END"
    case "DontCountHits" => "0"
    case "IsDownload" => "0"
    case "IsRefresh" => "row_nr % 10"
    case "IsLink" => "row_nr % 2"
    case _ => "row_nr % 100"

  private def textExpr(name: String): String = name match
    case "SearchPhrase" =>
      "CASE WHEN row_nr % 3 = 0 THEN '' ELSE 'phrase' || (row_nr % 1000) END"
    case "URL" =>
      "CASE WHEN row_nr % 4 = 0 THEN 'https://www.google.com/' || (row_nr % 100) " +
        "ELSE 'https://example.com/' || (row_nr % 100) END"
    case "Title" =>
      "CASE WHEN row_nr % 6 = 0 THEN 'Google ' || (row_nr % 50) ELSE 'page ' || (row_nr % 50) END"
    case "Referer" =>
      "CASE WHEN row_nr % 5 = 0 THEN '' ELSE 'https://www.example.com/' || (row_nr % 20) END"
    case "MobilePhoneModel" => "CASE WHEN row_nr % 2 = 0 THEN '' ELSE 'phone' || (row_nr % 5) END"
    case _ => "'x'"
