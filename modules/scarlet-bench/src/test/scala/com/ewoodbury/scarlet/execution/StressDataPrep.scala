package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager}

/**
 * Generates the data the nightly stress job needs: TPC-H at a scale factor and a generated
 * ClickBench `hits` table, both as uncompressed Parquet. Run it with `make stress-data`; the
 * nightly job (`make stress-nightly`) then points `make stress-c4` at the files it writes.
 *
 * TPC-H comes from DuckDB `dbgen`, as in [[DuckDbProfile]]. The `hits` table is generated with
 * the same expressions `DuckDbProfile` uses for its small tables, over `range(rows)`, so the
 * stress harness sees the same column order and value distribution it saw in the C4 runs.
 * Existing files are left alone, so re-running the job is cheap.
 */
object StressDataPrep:

  private val tpchTables: Vector[String] = Vector(
    "customer",
    "lineitem",
    "nation",
    "orders",
    "part",
    "partsupp",
    "region",
    "supplier",
  )

  def main(args: Array[String]): Unit =
    val dir = Paths.get(argStr(args, "--dir", "target/stress-data"))
    val scale = argStr(args, "--scale", "1.0").toDouble
    val hitsRows = argInt(args, "--hits-rows", 1000000)
    val tpchDir = dir.resolve("tpch-sf-" + scale.toString)
    val hitsPath = dir.resolve("click").resolve("hits" + hitsRows.toString + ".parquet")
    if Files.exists(tpchDir.resolve("lineitem.parquet")) && Files.exists(hitsPath) then
      println(s"stress data already present under $dir; leaving it alone")
    else
      Class.forName("org.duckdb.DuckDBDriver")
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        if !Files.exists(tpchDir.resolve("lineitem.parquet")) then generateTpch(connection, tpchDir, scale)
        if !Files.exists(hitsPath) then generateHits(connection, hitsPath, hitsRows)
      finally connection.close()
      println(s"stress data ready: $tpchDir and $hitsPath")

  private def generateTpch(connection: Connection, dir: Path, scale: Double): Unit =
    Files.createDirectories(dir.resolve("queries"))
    execute(connection, "INSTALL tpch")
    execute(connection, "LOAD tpch")
    execute(connection, s"CALL dbgen(sf = $scale)")
    tpchTables.foreach { name =>
      val path = dir.resolve(s"$name.parquet")
      execute(
        connection,
        s"COPY $name TO '${sqlPath(path.toAbsolutePath)}' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)",
      )
    }
    queryStatements(connection).foreach { case (number, sql) =>
      Files.writeString(dir.resolve("queries").resolve(s"Q$number.sql"), sql)
    }

  /** The 22 TPC-H statements, numbered as `tpch_queries` numbers them. */
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private def queryStatements(connection: Connection): Vector[(Int, String)] =
    val statement = connection.createStatement()
    try
      val rows = statement.executeQuery("SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr")
      try
        val out = Vector.newBuilder[(Int, String)]
        while rows.next() do out += (rows.getInt(1) -> rows.getString(2))
        out.result()
      finally rows.close()
    finally statement.close()

  private def generateHits(connection: Connection, path: Path, rows: Int): Unit =
    Files.createDirectories(path.getParent)
    execute(
      connection,
      "COPY (" + hitsSelect(rows) + ") TO '" + sqlPath(path.toAbsolutePath) +
        "' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED, ROW_GROUP_SIZE 65536)",
    )

  private def hitsSelect(rows: Int): String =
    val columns = HitsLoad.fields.map { field =>
      val expr = field.kind match
        case LoadKind.Int64 => s"CAST(${longExpr(field.name)} AS BIGINT)"
        case LoadKind.Epoch => s"CAST($epochExpr AS TIMESTAMP)"
        case LoadKind.Day => s"CAST($dayExpr AS DATE)"
        case LoadKind.Utf8 => s"CAST(${textExpr(field.name)} AS VARCHAR)"
      s"$expr AS ${quote(field.name)}"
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

  private def execute(connection: Connection, sql: String): Unit =
    val statement = connection.createStatement()
    try statement.execute(sql)
    finally statement.close()

  private def quote(name: String): String = "\"" + name.replace("\"", "\"\"") + "\""

  private def sqlPath(path: Path): String = path.toString.replace("'", "''")

  private def argStr(args: Array[String], key: String, default: String): String =
    val idx = args.indexOf(key)
    if idx >= 0 && idx + 1 < args.length then args(idx + 1) else default

  private def argInt(args: Array[String], key: String, default: Int): Int =
    argStr(args, key, default.toString).toInt
