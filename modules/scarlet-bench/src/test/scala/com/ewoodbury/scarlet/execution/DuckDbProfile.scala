package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.internal.{WideInput}

import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager, ResultSet}
import java.time.{LocalDate, LocalDateTime, ZoneOffset}
import java.util.Locale

import jdk.jfr.{Configuration, Recording}

import scala.util.Try

import org.duckdb.{DuckDBAppender, DuckDBConnection}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, QueryOptions, Row, TableSource}
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.LocalTaskScheduler
import com.ewoodbury.scarlet.sql.{PreparedQuery, QueryResult, Sql, SqlParam}
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.EngineConfig

/** One Java record used by the embedded ingest comparison. */
final case class ProfileIntPair(k: Int, v: Int)

/**
 * Assignment 232. Times Scarlet against DuckDB JDBC on the same Parquet files.
 *
 * ClickBench uses the published statements and the published `hits` column order from
 * [[HitsLoad]]. The official hits file is about 14 GiB, so this machine generates a smaller table
 * and records the row count. TPC-H uses DuckDB `dbgen` exported as uncompressed Parquet. A query
 * whose order key disagrees, or that either engine rejects, is flagged and not timed. Rows that
 * share an order key are timed with status `tie`.
 */
object DuckDbProfile:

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

  final case class Settings(
      threads: Int,
      warmup: Int,
      rounds: Int,
      hits: Int,
      scale: Double,
      part: String,
      query: String,
      jfrDir: String,
      dir: Path,
  )

  final case class NamedSql(name: String, sql: String)

  final case class Timed(
      name: String,
      scarletMs: String,
      duckMs: String,
      ratio: String,
      hypothesis: String,
      status: String,
  )

  def main(args: Array[String]): Unit =
    val settings = readSettings()
    val savedConf = EngineConfig.get
    val savedRuntime = ScarletRuntime.get
    val scheduler = new LocalTaskScheduler(settings.threads)
    try
      EngineConfig.set(
        savedConf.copy(
          threadPoolSize = settings.threads,
          columnarBatchSize = 8192,
          defaultPartitions = settings.threads,
          columnarExecution = true,
          spillEnabled = false,
        ),
      )
      ScarletRuntime.set(savedRuntime.copy(scheduler = scheduler))
      val _ = Class.forName("org.duckdb.DuckDBDriver")
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        execute(connection, s"SET threads TO ${settings.threads}")
        execute(connection, "SET enable_progress_bar = false")
        println(banner(connection, settings))
        if settings.jfrDir.nonEmpty && settings.query.isEmpty then
          System.err.println("PROFILE_JFR_DIR is set but PROFILE_QUERY is empty; not recording")
        runSuite(settings, "embedded")(embedded(connection, settings))
        runSuite(settings, "tpch")(tpch(connection, settings))
        runSuite(settings, "click")(click(connection, settings))
      finally connection.close()
    finally
      try scheduler.shutdown()
      finally
        EngineConfig.set(savedConf)
        ScarletRuntime.set(savedRuntime)

  private def readSettings(): Settings =
    val threads = envInt("PROFILE_THREADS", Runtime.getRuntime.availableProcessors)
    val dir = Paths.get(envText("PROFILE_DIR", "modules/scarlet-bench/target/profile-232"))
    Files.createDirectories(dir)
    Settings(
      threads = math.max(1, threads),
      warmup = math.max(0, envInt("PROFILE_WARMUP", 2)),
      rounds = math.max(1, envInt("PROFILE_ROUNDS", 5)),
      hits = math.max(1, envInt("PROFILE_HITS", 100000)),
      scale = envDouble("PROFILE_SF", 1.0),
      part = envText("PROFILE_PART", "all"),
      query = envText("PROFILE_QUERY", ""),
      jfrDir = envText("PROFILE_JFR_DIR", ""),
      dir = dir,
    )

  private def banner(connection: Connection, settings: Settings): String =
    val version = scalar(connection, "SELECT version()")
    val heap = Runtime.getRuntime.maxMemory / (1024L * 1024L)
    val queryNote = if settings.query.isEmpty then "" else s" query=${settings.query}"
    val jfrNote = if settings.jfrDir.isEmpty then "" else s" jfr=${settings.jfrDir}"
    s"PROFILE threads=${settings.threads} warmup=${settings.warmup} rounds=${settings.rounds} " +
      s"hits=${settings.hits} sf=${settings.scale} part=${settings.part}$queryNote$jfrNote " +
      s"duckdb=$version jdk=${System.getProperty("java.version")} " +
      s"os=${System.getProperty("os.name")} ${System.getProperty("os.arch")} heapMiB=$heap " +
      "officialHitsBytes=14779976446 (not downloaded; 16 GiB RAM)"

  private def wanted(settings: Settings, name: String): Boolean =
    settings.part == "all" || settings.part == name

  /** `PROFILE_QUERY` is empty or a comma-separated list of query names (`Q7`, `Q05`). */
  private def queryNames(settings: Settings): Set[String] =
    settings.query.split(',').iterator.map(_.trim).filter(_.nonEmpty).toSet

  private def selected(settings: Settings, queries: Vector[NamedSql]): Vector[NamedSql] =
    val names = queryNames(settings)
    if names.isEmpty then queries
    else
      val picked = queries.filter(query => names.contains(query.name))
      if picked.isEmpty then
        System.err.println(s"PROFILE_QUERY ${settings.query} matched no query")
      picked

  private def runSuite(settings: Settings, name: String)(body: => Unit): Unit =
    if wanted(settings, name) then
      attempt(body) match
        case scala.util.Success(_) => ()
        case scala.util.Failure(error) =>
          val message = Option(error.getMessage).getOrElse("")
          System.err.println(s"SUITE $name failed: ${error.getClass.getSimpleName}: $message")
          error.printStackTrace(System.err)

  private def embedded(connection: Connection, settings: Settings): Unit =
    println("SUITE embedded")
    val n = math.min(settings.hits, 100000)
    val keys = Array.tabulate(n)(identity)
    val values = Array.tabulate(n)(index => index * 3)
    val connect = time(settings.warmup, settings.rounds) { () =>
      val opened = DriverManager.getConnection("jdbc:duckdb:")
      try execute(opened, "SELECT 1")
      finally opened.close()
    }
    val schedulerMs = time(settings.warmup, settings.rounds) { () =>
      val local = new LocalTaskScheduler(1)
      try
        val one = DatasetPlans.ofColumns(Vector(WideInput.ints("k", Array(1))), 1)
        consume(Sql.run("select k from t", Map("t" -> one)))
      finally local.shutdown()
    }
    println(
      s"embedded connection-open duckdb=${ms(connect)} ms scarlet-scheduler=${ms(schedulerMs)} ms",
    )
    val scarletIngest = time(settings.warmup, settings.rounds) { () =>
      val table = DatasetPlans.ofColumns(
        Vector(WideInput.ints("k", keys), WideInput.ints("v", values)),
        1,
      )
      consume(Sql.run("select sum(v) from ingest", Map("ingest" -> table)))
    }
    val duckIngest = time(settings.warmup, settings.rounds) { () =>
      loadInts(connection, keys, values)
      consumeDuck(connection, "SELECT sum(v) FROM ingest")
    }
    val scarletSum = scalarText(
      Sql.run("select sum(v) from ingest", Map("ingest" -> intsTable(keys, values))),
    )
    val duckSum = scalar(connection, "SELECT sum(v) FROM ingest")
    val ingestStatus = if cellsAgree(scarletSum, duckSum) then "match" else "mismatch"
    println(
      s"embedded array-ingest+sum n=$n scarlet=${ms(scarletIngest)} ms duckdb=${ms(duckIngest)} ms " +
        s"ratio=${ms(ratio(scarletIngest, duckIngest))} status=$ingestStatus " +
        s"scarlet=$scarletSum duckdb=$duckSum",
    )
    val recordCount = math.min(n, 20000)
    val records = Vector.tabulate(recordCount)(index => ProfileIntPair(index, index * 3))
    val scarletRecords = time(settings.warmup, settings.rounds) { () =>
      consume(Sql.run("select sum(v) from ingest", Map("ingest" -> Dataset.fromRecords(records))))
    }
    val duckRecords = time(settings.warmup, settings.rounds) { () =>
      loadRecords(connection, records)
      consumeDuck(connection, "SELECT sum(v) FROM ingest")
    }
    println(
      s"embedded record-ingest+sum n=$recordCount scarlet=${ms(scarletRecords)} ms " +
        s"duckdb=${ms(duckRecords)} ms ratio=${ms(ratio(scarletRecords, duckRecords))}",
    )
    val prepared = PreparedQuery.prepare("select sum(v) from ingest where k > ?")
    val table = intsTable(keys, values)
    loadInts(connection, keys, values)
    val duckPrepared = connection.prepareStatement("SELECT sum(v) FROM ingest WHERE k > ?")
    try
      val scarletPrepared = time(settings.warmup, settings.rounds) { () =>
        consume(prepared.run(Map("ingest" -> table), Seq(SqlParam.Int(0L)), QueryOptions.default))
      }
      val duckPreparedMs = time(settings.warmup, settings.rounds) { () =>
        duckPrepared.setLong(1, 0L)
        val rs = duckPrepared.executeQuery()
        try
          val _ = readRows(rs)
        finally rs.close()
      }
      println(
        s"embedded prepared-sum n=$n scarlet=${ms(scarletPrepared)} ms " +
          s"duckdb=${ms(duckPreparedMs)} ms ratio=${ms(ratio(scarletPrepared, duckPreparedMs))}",
      )
    finally duckPrepared.close()
    val scarletScan = time(settings.warmup, settings.rounds) { () =>
      val _ = countResult(Sql.run("select k, v from ingest", Map("ingest" -> table)))
    }
    val duckScan = time(settings.warmup, settings.rounds) { () =>
      val _ = countDuck(connection, "SELECT k, v FROM ingest")
    }
    val scarletCount = countResult(Sql.run("select k, v from ingest", Map("ingest" -> table)))
    val duckCount = countDuck(connection, "SELECT k, v FROM ingest")
    val scanStatus = if scarletCount == duckCount then "match" else "mismatch"
    println(
      s"embedded full-scan n=$n scarlet=${ms(scarletScan)} ms duckdb=${ms(duckScan)} ms " +
        s"ratio=${ms(ratio(scarletScan, duckScan))} status=$scanStatus " +
        s"rows=$scarletCount/$duckCount hypothesis=result materialization",
    )

  private def intsTable(keys: Array[Int], values: Array[Int]): Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.ints("k", keys), WideInput.ints("v", values)), 1)

  private def openIngest(connection: Connection): DuckDBAppender =
    execute(connection, "DROP TABLE IF EXISTS ingest")
    execute(connection, "CREATE TABLE ingest(k INTEGER, v INTEGER)")
    connection
      .unwrap(classOf[DuckDBConnection])
      .createAppender(DuckDBConnection.DEFAULT_SCHEMA, "ingest")

  private def loadInts(connection: Connection, keys: Array[Int], values: Array[Int]): Unit =
    val appender = openIngest(connection)
    try
      keys.indices.foreach { index =>
        val _ = appender.beginRow().append(keys(index)).append(values(index)).endRow()
      }
    finally appender.close()

  private def loadRecords(connection: Connection, records: Vector[ProfileIntPair]): Unit =
    val appender = openIngest(connection)
    try
      records.foreach { row =>
        val _ = appender.beginRow().append(row.k).append(row.v).endRow()
      }
    finally appender.close()

  private def tpch(connection: Connection, settings: Settings): Unit =
    println("SUITE tpch")
    val dir = settings.dir.resolve("tpch-sf-" + settings.scale.toString)
    Files.createDirectories(dir)
    execute(connection, "INSTALL tpch")
    execute(connection, "LOAD tpch")
    val marker = dir.resolve("lineitem.parquet")
    if !Files.exists(marker) then
      System.err.println(s"generating TPC-H sf=${settings.scale}")
      execute(connection, s"CALL dbgen(sf = ${settings.scale})")
      tpchTables.foreach { name =>
        val path = dir.resolve(s"$name.parquet").toAbsolutePath
        execute(
          connection,
          s"COPY $name TO '${sqlPath(path)}' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)",
        )
      }
    tpchTables.foreach { name =>
      execute(connection, s"DROP TABLE IF EXISTS $name")
      execute(connection, s"DROP VIEW IF EXISTS $name")
      val path = dir.resolve(s"$name.parquet").toAbsolutePath
      execute(
        connection,
        s"CREATE VIEW $name AS SELECT * FROM read_parquet('${sqlPath(path)}')",
      )
    }
    val sources = tpchTables.map { name =>
      val path = dir.resolve(s"$name.parquet")
      name -> ParquetReader.source(path, schemaOf(connection, path))
    }.toMap
    val bytes = tpchTables.map(name => Files.size(dir.resolve(s"$name.parquet"))).sum
    val lineCount = scalar(connection, "SELECT count(*) FROM lineitem")
    println(s"tpch parquetBytes=$bytes lineitemRows=$lineCount")
    val queries =
      duckRows(connection, "SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr")
        .map { row =>
          NamedSql(s"Q${row.lift(0).getOrElse("?")}", row.lift(1).getOrElse(""))
        }
    report("TPC-H", runQueries(connection, selected(settings, queries), sources, settings))

  private def click(connection: Connection, settings: Settings): Unit =
    println("SUITE click")
    val dir = settings.dir.resolve("click")
    Files.createDirectories(dir)
    val provided = sys.env.get("PROFILE_HITS_PATH").filter(_.trim.nonEmpty)
    val path = ProfileCompare.resolveHitsPath(provided, dir.resolve("hits-" + settings.hits.toString + ".parquet"), Files.exists(_)) match
      case Right(resolved) => resolved
      case Left(message) => throw new IllegalStateException(message)
    if provided.isEmpty && !Files.exists(path) then
      System.err.println(s"generating hits rows=${settings.hits}")
      execute(
        connection,
        "COPY (" + hitsSelect(settings.hits) + ") TO '" + sqlPath(path.toAbsolutePath) +
          "' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED, ROW_GROUP_SIZE 65536)",
      )
    execute(connection, "DROP VIEW IF EXISTS hits")
    execute(
      connection,
      s"CREATE VIEW hits AS SELECT * FROM read_parquet('${sqlPath(path.toAbsolutePath)}')",
    )
    val sources = Map("hits" -> ParquetReader.source(path, hitsSchema))
    val rowCount = scalar(connection, "SELECT count(*) FROM hits")
    println(
      s"click parquetBytes=${Files.size(path)} rows=$rowCount columns=${hitsSchema.length}",
    )
    val queries = clickSql.zipWithIndex.map { (sql, index) =>
      NamedSql("Q" + twoDigits(index), sql)
    }
    report("ClickBench", runQueries(connection, selected(settings, queries), sources, settings))

  private def hitsSchema: Vector[ColumnField] =
    HitsLoad.fields.map { field =>
      val kind = field.kind match
        case LoadKind.Int64 => ColumnKind.Int64
        case LoadKind.Epoch => ColumnKind.Timestamp
        case LoadKind.Day => ColumnKind.Date
        case LoadKind.Utf8 => ColumnKind.Utf8
      ColumnField(field.name, kind)
    }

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

  private def runQueries(
      connection: Connection,
      queries: Vector[NamedSql],
      sources: Map[String, TableSource],
      settings: Settings,
  ): Vector[Timed] =
    val tables = sources.map((name, source) => name -> Dataset.fromSource(source))
    queries.map { query =>
      System.err.println(s"query ${query.name}")
      val scarlet = attempt(render(Sql.run(query.sql, tables)))
      val duck = attempt(duckRows(connection, query.sql))
      (scarlet.toOption, duck.toOption) match
        case (Some(left), Some(right)) =>
          timedStatus(query.sql, left, right)
            .orElse(tieLimitStatus(connection, query.sql, left, right)) match
            case Some(status) =>
              attempt {
                val _ = Vector.fill(settings.warmup) {
                  consume(Sql.run(query.sql, tables))
                  consumeDuck(connection, query.sql)
                }
                val scarletMs = timeScarlet(settings, query.name) { () =>
                  consume(Sql.run(query.sql, tables))
                }
                val duckMs = time(0, settings.rounds) { () =>
                  consumeDuck(connection, query.sql)
                }
                Timed(
                  query.name,
                  ms(scarletMs),
                  ms(duckMs),
                  ms(ratio(scarletMs, duckMs)),
                  hypothesis(query.sql),
                  status,
                )
              } match
                case scala.util.Success(line) =>
                  println(show(line))
                  line
                case scala.util.Failure(error) =>
                  val line = Timed(
                    query.name,
                    "",
                    "",
                    "",
                    hypothesis(query.sql),
                    "unsupported " + clip(errorText(error)),
                  )
                  println(show(line))
                  line
            case None =>
              val line = Timed(
                query.name,
                "",
                "",
                "",
                hypothesis(query.sql),
                "mismatch " + clip(diffText(left, right)),
              )
              println(show(line))
              line
        case _ =>
          val why = failureText(scarlet) + " | " + failureText(duck)
          val line =
            Timed(query.name, "", "", "", hypothesis(query.sql), "unsupported " + clip(why))
          println(show(line))
          line
    }

  private def report(title: String, rows: Vector[Timed]): Unit =
    println(s"RANKED $title")
    println("query\tscarlet_p50_ms\tduckdb_p50_ms\tratio\thypothesis\tstatus")
    rows
      .sortBy { row =>
        val value = row.ratio.toDoubleOption.getOrElse(-1.0)
        -value
      }
      .foreach(row => println(show(row)))

  private def show(row: Timed): String =
    s"${row.name}\t${row.scarletMs}\t${row.duckMs}\t${row.ratio}\t${row.hypothesis}\t${row.status}"

  private def hypothesis(sql: String): String =
    val text = sql.toLowerCase(Locale.ROOT)
    if text.contains(" join ") then "join"
    else if text.contains("group by") then "group and aggregate"
    else if text.contains("order by") then "sort"
    else if text.contains(" like ") then "string match"
    else if text.contains("count(distinct") then "distinct"
    else "scan"

  private def timedStatus(
      sql: String,
      left: Vector[Vector[String]],
      right: Vector[Vector[String]],
  ): Option[String] =
    val ordered = sql.toLowerCase(Locale.ROOT).contains("order by")
    if ProfileCompare.rowsAgree(left, right, ordered) then Some("match")
    // Same rows in a different order, with the same order-key values, differ only in tie order.
    else if ProfileCompare.rowsAgree(left, right, ordered = false) && keysAgree(sql, left, right)
    then Some("tie")
    else None

  /** True when the first `ORDER BY` key is descending. */
  private def descending(sql: String): Boolean =
    val lower = sql.toLowerCase(java.util.Locale.ROOT)
    lower.lastIndexOf("order by") match
      case at if at >= 0 => """(?i)\bdesc\b""".r.findFirstIn(lower.substring(at)).isDefined
      case _ => false

  /** Tie-cutoff validation against a DuckDB `FETCH FIRST ... WITH TIES` reference. */
  private def tieLimitStatus(
      connection: Connection,
      sql: String,
      left: Vector[Vector[String]],
      right: Vector[Vector[String]],
  ): Option[String] =
    val ordered = sql.toLowerCase(Locale.ROOT).contains("order by")
    val referenceOpt =
      for
        referenceSql <- ProfileCompare.tieReferenceSql(sql)
        reference <- attempt(duckRows(connection, referenceSql)).toOption
      yield reference
    referenceOpt.flatMap { reference =>
      if ordered then
        for
          limit <- ProfileCompare.limitOf(sql)
          width <- left.headOption.orElse(right.headOption).map(_.length)
          keyIndex <- keyColumn(sql, width)
          if ProfileCompare.tieLimit(left, right, reference, limit, keyIndex, descending(sql))
        yield "tie-limit"
      else
        ProfileCompare.limitOf(sql).filter(limit =>
          ProfileCompare.unorderedLimit(left, right, reference, limit),
        ).map(_ => "tie-limit")
    }

  private def keysAgree(
      sql: String,
      left: Vector[Vector[String]],
      right: Vector[Vector[String]],
  ): Boolean =
    val width = left.headOption.orElse(right.headOption).map(_.length).getOrElse(0)
    keyColumn(sql, width) match
      case None => true
      case Some(index) =>
        left.forall(_.length > index) && right.forall(_.length > index) &&
        column(left, index) == column(right, index)

  private def column(rows: Vector[Vector[String]], index: Int): Vector[String] =
    rows.map(row => normalizeCell(row.lift(index).getOrElse(""))).sorted

  private def keyColumn(sql: String, width: Int): Option[Int] =
    val lower = sql.toLowerCase(Locale.ROOT)
    if width <= 0 then None
    else if !lower.contains("order by") then Some(width - 1)
    else
      orderKey(sql).flatMap { token =>
        if token.startsWith("count(") then Some(width - 1)
        else if token.forall(_.isDigit) then
          token.toIntOption.filter(number => number >= 1 && number <= width).map(_ - 1)
        else
          val items = selectItems(sql)
          val alias = items.zipWithIndex.collectFirst {
            case (item, index) if hasAlias(item, token) => index
          }
          val named = items.zipWithIndex.collectFirst {
            case (item, index) if bare(item) == token => index
          }
          val starred =
            if items.exists(item => item.trim == "*") then
              hitsSchema.zipWithIndex.collectFirst {
                case (field, index) if field.name.toLowerCase(Locale.ROOT) == token => index
              }
            else None
          alias.orElse(named).orElse(starred).filter(index => index >= 0 && index < width)
      }

  private def hasAlias(item: String, token: String): Boolean =
    val parts = item.toLowerCase(Locale.ROOT).trim.split("\\s+").toVector
    val marker = parts.lift(parts.length - 2).getOrElse("")
    val alias = parts.lift(parts.length - 1).getOrElse("")
    parts.length >= 2 && marker == "as" && alias == token

  private def bare(item: String): String =
    val parts = item.trim.split("\\s+").toVector
    val marker = parts.lift(parts.length - 2).getOrElse("").toLowerCase(Locale.ROOT)
    val body =
      if parts.length >= 2 && marker == "as" then parts.dropRight(2).mkString(" ")
      else item.trim
    body.toLowerCase(Locale.ROOT).replaceAll("\\s+", " ")

  private def selectItems(sql: String): Vector[String] =
    val lower = sql.toLowerCase(Locale.ROOT)
    val selectAt = lower.indexOf("select")
    if selectAt < 0 then Vector.empty
    else
      val body = sql.substring(selectAt + "select".length)
      val fromAt = indexOfTop(body, "from")
      if fromAt < 0 then Vector.empty
      else splitCommas(body.substring(0, fromAt)).map(_.trim).filter(_.nonEmpty)

  private def orderKey(sql: String): Option[String] =
    val lower = sql.toLowerCase(Locale.ROOT)
    val at = lower.lastIndexOf("order by")
    if at < 0 then None
    else
      val raw = takeOrderExpr(sql.substring(at + "order by".length)).trim
      val text = raw.toLowerCase(Locale.ROOT).replaceAll("\\s+", " ")
      if text.isEmpty then None else Some(text)

  private final case class Take(buf: String, depth: Int, quote: Char, done: Boolean)

  private def takeOrderExpr(text: String): String =
    text.zipWithIndex
      .foldLeft(Take("", 0, 0.toChar, false)) { (take, item) =>
        val (ch, index) = item
        if take.done then take
        else if take.depth == 0 && take.quote == 0.toChar && stopAt(text, index) then
          take.copy(done = true)
        else if take.quote != 0.toChar then
          val next = if ch == take.quote then 0.toChar else take.quote
          take.copy(buf = take.buf + ch, quote = next)
        else if ch == '\'' || ch == '"' then take.copy(buf = take.buf + ch, quote = ch)
        else if ch == '(' then take.copy(buf = take.buf + ch, depth = take.depth + 1)
        else if ch == ')' then take.copy(buf = take.buf + ch, depth = math.max(0, take.depth - 1))
        else if take.depth == 0 && ch == ',' then take.copy(done = true)
        else take.copy(buf = take.buf + ch)
      }
      .buf

  private def stopAt(text: String, index: Int): Boolean =
    val rest = text.substring(index).dropWhile(_.isWhitespace)
    val word = rest.takeWhile(_.isLetter).toLowerCase(Locale.ROOT)
    val boundary = rest.lift(word.length).forall(ch => !ch.isLetterOrDigit && ch != '_')
    boundary && StopWords.contains(word)

  private val StopWords: Set[String] = Set("limit", "offset", "asc", "desc", "nulls", "fetch")

  private final case class Walk(depth: Int, quote: Char, found: Int, word: String, start: Int)

  private def indexOfTop(text: String, word: String): Int =
    val target = word.toLowerCase(Locale.ROOT)
    val walked = text.zipWithIndex.foldLeft(Walk(0, 0.toChar, -1, "", -1)) { (walk, item) =>
      val (ch, index) = item
      if walk.found >= 0 then walk
      else if walk.quote != 0.toChar then
        val next = if ch == walk.quote then 0.toChar else walk.quote
        walk.copy(quote = next, word = "", start = -1)
      else if ch == '\'' || ch == '"' then walk.copy(quote = ch, word = "", start = -1)
      else if ch == '(' then walk.copy(depth = walk.depth + 1, word = "", start = -1)
      else if ch == ')' then walk.copy(depth = math.max(0, walk.depth - 1), word = "", start = -1)
      else if walk.depth == 0 && (ch.isLetterOrDigit || ch == '_') then
        val start = if walk.word.isEmpty then index else walk.start
        walk.copy(word = walk.word + ch, start = start)
      else if walk.depth == 0 && walk.word.toLowerCase(Locale.ROOT) == target then
        walk.copy(found = walk.start, word = "", start = -1)
      else walk.copy(word = "", start = -1)
    }
    if walked.found >= 0 then walked.found
    else if walked.word.toLowerCase(Locale.ROOT) == target then walked.start
    else -1

  private def splitCommas(text: String): Vector[String] =
    val (done, last, _, _) =
      text.foldLeft((Vector.empty[String], "", 0, 0.toChar)) { (state, ch) =>
        val (parts, buf, depth, quote) = state
        if quote != 0.toChar then
          val next = if ch == quote then 0.toChar else quote
          (parts, buf + ch, depth, next)
        else if ch == '\'' || ch == '"' then (parts, buf + ch, depth, ch)
        else if ch == '(' then (parts, buf + ch, depth + 1, quote)
        else if ch == ')' then (parts, buf + ch, math.max(0, depth - 1), quote)
        else if ch == ',' && depth == 0 then (parts :+ buf, "", 0, quote)
        else (parts, buf + ch, depth, quote)
      }
    done :+ last

  private def normalizeCell(text: String): String =
    Try(LocalDate.parse(text)).toOption match
      case Some(day) => day.toEpochDay.toString
      case None =>
        Try(BigDecimal(text)).toOption match
          case Some(number) => number.bigDecimal.stripTrailingZeros.toPlainString
          case None => normalizeTime(text)

  private def normalizeTime(text: String): String =
    timestampMicros(text).getOrElse(text)

  private def timestampMicros(text: String): Option[String] =
    val iso = text.trim.replace(' ', 'T')
    val trimmed = if iso.endsWith("Z") then iso.dropRight(1) else iso
    Try(LocalDateTime.parse(trimmed)).toOption.map { moment =>
      val seconds = moment.toEpochSecond(ZoneOffset.UTC)
      val extra = moment.getNano.toLong / 1000L
      (seconds * 1000000L + extra).toString
    }

  private def diffText(left: Vector[Vector[String]], right: Vector[Vector[String]]): String =
    s"scarletRows=${left.length} duckRows=${right.length} scarlet=${clip(left.take(2).toString)} " +
      s"duck=${clip(right.take(2).toString)}"

  /** `Try` skips fatal errors. One query running out of heap must not end the profile. */
  @scala.annotation.nowarn("id=E235") // Scala 3.10 rejects a bare catch of Throwable.
  private def attempt[A](body: => A): Try[A] =
    try scala.util.Success(body)
    catch case error: Throwable => scala.util.Failure[A](error)

  private def errorText(error: Throwable): String =
    error.getClass.getSimpleName + ": " + Option(error.getMessage).getOrElse("")

  private def failureText(tried: Try[Vector[Vector[String]]]): String = tried match
    case scala.util.Success(_) => "ok"
    case scala.util.Failure(error) => errorText(error)

  private def clip(text: String): String =
    val flat = text.replace('\n', ' ').replace('\t', ' ')
    if flat.length <= 180 then flat else flat.take(180)

  private def render(result: QueryResult): Vector[Vector[String]] =
    val rows = result match
      case QueryResult.Value(value, _) => Vector(Vector(value.toString))
      case QueryResult.Rows(found) =>
        found.collect().toVector.map(row => row.cells.map(cellText))
    if rows.length > 100000 then throw new IllegalStateException(s"result has ${rows.length} rows")
    rows

  private def cellText(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(value) => value.toString
    case Cell.Int64(value) => value.toString
    case Cell.Float64(value) => value.toString
    case Cell.Float32(value) => value.toString
    case Cell.Bool(value) => value.toString
    case Cell.Utf8(value) => value
    case Cell.Decimal(_, scale, value) => BigDecimal(value, scale).bigDecimal.toPlainString
    case Cell.Date(days) => LocalDate.ofEpochDay(days.toLong).toString
    case Cell.Timestamp(micros) => micros.toString
    case Cell.Time(micros) => micros.toString
    case Cell.Binary(_) => "binary"
    case Cell.Uuid(msb, lsb) => s"$msb:$lsb"

  private def consume(result: QueryResult): Int = render(result).length

  private def countResult(result: QueryResult): Int = result match
    case QueryResult.Value(_, _) => 1
    case QueryResult.Rows(found) => found.collect().size

  private def countDuck(connection: Connection, sql: String): Int =
    val statement = connection.createStatement()
    try
      val rs = statement.executeQuery(sql)
      try Iterator.continually(rs.next()).takeWhile(identity).size
      finally rs.close()
    finally statement.close()

  private def consumeDuck(connection: Connection, sql: String): Int =
    duckRows(connection, sql).length

  private def scalarText(result: QueryResult): String =
    render(result).flatten.mkString(",")

  private def cellsAgree(left: String, right: String): Boolean =
    ProfileCompare.cellsAgree(left, right)

  private def schemaOf(connection: Connection, path: Path): Vector[ColumnField] =
    val quoted = sqlPath(path.toAbsolutePath)
    val rich =
      "SELECT name, type, CASE WHEN COALESCE(converted_type, '') <> '' THEN converted_type " +
        "ELSE COALESCE(logical_type, '') END, COALESCE(precision, 0), COALESCE(scale, 0), " +
        "COALESCE(num_children, 0) FROM parquet_schema('" + quoted + "')"
    val plain =
      "SELECT name, type, COALESCE(converted_type, ''), COALESCE(precision, 0), " +
        "COALESCE(scale, 0), COALESCE(num_children, 0) FROM parquet_schema('" + quoted + "')"
    val rows = Try(duckRows(connection, rich)).getOrElse(duckRows(connection, plain))
    val fields = rows.flatMap(leafOf)
    if fields.isEmpty then
      throw new IllegalStateException(s"no columns in ${path.getFileName}: ${rows.take(4)}")
    fields

  private def leafOf(row: Vector[String]): Option[ColumnField] =
    val name = row.lift(0).getOrElse("")
    val physical = row.lift(1).getOrElse("").toUpperCase(Locale.ROOT)
    val converted = row.lift(2).getOrElse("").toUpperCase(Locale.ROOT)
    val precision = row.lift(3).flatMap(_.toIntOption).getOrElse(0)
    val scale = row.lift(4).flatMap(_.toIntOption).getOrElse(0)
    val children = row.lift(5).flatMap(_.toIntOption).getOrElse(0)
    val group = name.isEmpty || name.toLowerCase(Locale.ROOT) == "schema" || children > 0 ||
      physical.isEmpty || physical == "NULL"
    if group then None
    else Some(ColumnField(name, kindOf(name, physical, converted, precision, scale)))

  private def kindOf(
      name: String,
      physical: String,
      converted: String,
      precision: Int,
      scale: Int,
  ): ColumnKind =
    val logical = converted.toUpperCase(Locale.ROOT)
    val (decimalPrecision, decimalScale) = decimalShape(logical, precision, scale)
    if logical.contains("DECIMAL") && decimalPrecision > 0 then
      ColumnKind.Decimal(decimalPrecision, decimalScale)
    else if logical.contains("TIMESTAMP") then ColumnKind.Timestamp
    else if logical.contains("DATE") then ColumnKind.Date
    else if logical == "UTF8" || logical == "JSON" || logical == "ENUM" ||
      logical.contains("STRING") || logical.contains("VARCHAR")
    then ColumnKind.Utf8
    else if physical == "INT32" then ColumnKind.Int32
    else if physical == "INT64" then ColumnKind.Int64
    else if physical == "FLOAT" then ColumnKind.Float32
    else if physical == "DOUBLE" then ColumnKind.Float64
    else if physical == "BOOLEAN" then ColumnKind.Bool
    else if physical == "BYTE_ARRAY" || physical == "FIXED_LEN_BYTE_ARRAY" then ColumnKind.Utf8
    else throw new IllegalStateException(s"column $name type $physical logical $converted")

  private def decimalShape(logical: String, precision: Int, scale: Int): (Int, Int) =
    if precision > 0 then (precision, scale)
    else
      val digits = logical.filter(ch => ch.isDigit || ch == ',')
      val parts = digits.split(",").toVector
      val parsedPrecision = parts.lift(0).flatMap(_.toIntOption).getOrElse(0)
      val parsedScale = parts.lift(1).flatMap(_.toIntOption).getOrElse(0)
      (parsedPrecision, parsedScale)

  /** Record the timed Scarlet rounds when this query was named and `PROFILE_JFR_DIR` is set. */
  private def timeScarlet(settings: Settings, name: String)(action: () => Unit): Double =
    jfrDestination(settings, name) match
      case None => time(0, settings.rounds)(action)
      case Some(destination) =>
        val recording = new Recording(Configuration.getConfiguration("profile"))
        try
          recording.setName(name)
          recording.setDestination(destination)
          recording.start()
          System.err.println(s"JFR $name -> $destination")
          val elapsed = time(0, settings.rounds)(action)
          recording.stop()
          elapsed
        finally recording.close()

  private def jfrDestination(settings: Settings, name: String): Option[Path] =
    if settings.jfrDir.isEmpty || !queryNames(settings).contains(name) then None
    else
      val dir = Paths.get(settings.jfrDir)
      Files.createDirectories(dir)
      Some(dir.resolve(s"$name.jfr"))

  private def time(warmup: Int, rounds: Int)(action: () => Unit): Double =
    val _ = Vector.fill(warmup)(action())
    val samples = Vector.fill(rounds) {
      val start = System.nanoTime()
      action()
      (System.nanoTime() - start).toDouble / 1e6
    }
    median(samples)

  private def ms(value: Double): String =
    val negative = value < 0.0
    val scaled = math.round(math.abs(value) * 1000.0)
    val whole = scaled / 1000L
    val frac = scaled % 1000L
    val digits = frac.toString
    val padded =
      if digits.length >= 3 then digits
      else if digits.length == 2 then "0" + digits
      else "00" + digits
    val sign = if negative then "-" else ""
    sign + whole.toString + "." + padded

  private def twoDigits(index: Int): String =
    val text = index.toString
    if text.length >= 2 then text else "0" + text

  private def median(samples: Vector[Double]): Double =
    val sorted = samples.sorted
    sorted.lift(sorted.length / 2).getOrElse(0.0)

  private def ratio(scarletMs: Double, duckMs: Double): Double =
    if duckMs <= 0.0 then scarletMs else scarletMs / duckMs

  private def execute(connection: Connection, sql: String): Unit =
    val statement = connection.createStatement()
    try
      val _ = statement.execute(sql)
    finally statement.close()

  private def scalar(connection: Connection, sql: String): String =
    duckRows(connection, sql).flatten.mkString(",")

  private def duckRows(connection: Connection, sql: String): Vector[Vector[String]] =
    val statement = connection.createStatement()
    try
      val rs = statement.executeQuery(sql)
      try readRows(rs)
      finally rs.close()
    finally statement.close()

  private def readRows(rs: ResultSet): Vector[Vector[String]] =
    val found = Iterator
      .continually(rs.next())
      .takeWhile(identity)
      .map(_ => readRow(rs))
      .take(100001)
      .toVector
    if found.length > 100000 then
      throw new IllegalStateException("result has more than 100000 rows")
    found

  private def readRow(rs: ResultSet): Vector[String] =
    val width = rs.getMetaData.getColumnCount
    (1 to width).toVector.map { index =>
      Option(rs.getString(index)).getOrElse("null")
    }

  private def quote(name: String): String = "\"" + name.replace("\"", "\"\"") + "\""

  private def sqlPath(path: Path): String = path.toString.replace("'", "''")

  private def envInt(name: String, default: Int): Int =
    sys.env.get(name).flatMap(_.toIntOption).getOrElse(default)

  private def envDouble(name: String, default: Double): Double =
    sys.env.get(name).flatMap(_.toDoubleOption).getOrElse(default)

  private def envText(name: String, default: String): String =
    sys.env.get(name).filter(_.nonEmpty).getOrElse(default)

  private def q(parts: String*): String = parts.mkString(" ")

  private def clickSql: Vector[String] = beforeWidths ++ Vector(widths) ++ afterWidths

  private def beforeWidths: Vector[String] = Vector(
    "SELECT COUNT(*) FROM hits",
    "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0",
    q("SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits"),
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
    q("SELECT UserID, COUNT(*) FROM hits", "GROUP BY UserID ORDER BY COUNT(*) DESC LIMIT 10"),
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
    q("SELECT SearchPhrase FROM hits WHERE SearchPhrase <> ''", "ORDER BY EventTime LIMIT 10"),
    q("SELECT SearchPhrase FROM hits WHERE SearchPhrase <> ''", "ORDER BY SearchPhrase LIMIT 10"),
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

  private def widths: String =
    val sums = (0 until 90).map(n => s"SUM(ResolutionWidth + $n)").mkString(", ")
    s"SELECT $sums FROM hits"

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
