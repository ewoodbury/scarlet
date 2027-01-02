package com.ewoodbury.scarlet.execution

import java.nio.file.Files
import java.sql.Connection

import com.ewoodbury.scarlet.parquet.ParquetReader

/**
 * The blind part of [[DuckDbProfile]] (1591): the `f`/`g`/`h`/`j`/`s`/`t`/`u`/`w` queries from the
 * blind-queries investigation, over TPC-H and `hits`.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.Var",
    "org.wartremover.warts.While",
    "org.wartremover.warts.IterableOps",
  ),
)
object BlindPart:

  def gatePassed(settings: DuckDbProfile.Settings): Boolean =
    val failures =
      DuckDbProfile.gateSuiteFailures.get.toList ++ DuckDbProfile.blindBudgetFailures.get.toList ++
        DuckDbProfile.gateRows.get.toList.collect {
          case (suite, name, status)
              if status != "refused" && !DuckDbProfile.acceptedStatuses.contains(status) &&
                !(DuckDbProfile.knownMismatches
                  .contains((suite, name)) && status.startsWith("mismatch")) =>
            s"$suite $name: $status"
        }
    val missing =
      if settings.query.nonEmpty then Nil
      else
        List(("TPC-H", 22), ("ClickBench", 43))
          .collect {
            case (suite, expected) if DuckDbProfile.wanted(settings, suiteKey(suite)) =>
              val found = DuckDbProfile.gateRows.get.count((s, _, _) => s == suite)
              s"$suite ran $found of $expected queries"
          }
          .filterNot(s => s.contains("ran 22 of 22") || s.contains("ran 43 of 43"))
    val problems = failures ++ missing
    if problems.isEmpty then println("MATCH_GATE pass")
    else
      println(s"MATCH_GATE fail: ${problems.mkString("; ")}")
      System.err.println(s"match gate failed: ${problems.mkString("; ")}")
    problems.isEmpty

  private def suiteKey(suite: String): String = if suite == "TPC-H" then "tpch" else "click"

  def runSuite(settings: DuckDbProfile.Settings, name: String)(body: => Unit): Unit =
    if DuckDbProfile.wanted(settings, name) then
      DuckDbProfile.attempt(body) match
        case scala.util.Success(_) => ()
        case scala.util.Failure(error) =>
          val message = Option(error.getMessage).getOrElse("")
          DuckDbProfile.gateSuiteFailures.updateAndGet(
            _ :+ s"SUITE $name failed: ${error.getClass.getSimpleName}: $message",
          )
          System.err.println(s"SUITE $name failed: ${error.getClass.getSimpleName}: $message")
          error.printStackTrace(System.err)

  /**
   * The blind part: the `f`/`g`/`h`/`j`/`s`/`t`/`u`/`w` queries from the blind-queries
   * investigation, over TPC-H and `hits` at the settings' scale. A refusal is printed as `refused`
   * and counted, not gated.
   */
  def blind(connection: Connection, settings: DuckDbProfile.Settings): Unit =
    println("SUITE blind")
    val dir = settings.dir.resolve("tpch-sf-" + settings.scale.toString)
    Files.createDirectories(dir)
    DuckDbProfile.execute(connection, "INSTALL tpch")
    DuckDbProfile.execute(connection, "LOAD tpch")
    val marker = dir.resolve("lineitem.parquet")
    if !Files.exists(marker) then
      System.err.println(s"generating TPC-H sf=${settings.scale}")
      DuckDbProfile.execute(connection, s"CALL dbgen(sf = ${settings.scale})")
      DuckDbProfile.tpchTables.foreach { name =>
        val path = DuckDbProfile.sqlPath(dir.resolve(s"$name.parquet").toAbsolutePath)
        DuckDbProfile.execute(
          connection,
          s"COPY $name TO '$path' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)",
        )
      }
    DuckDbProfile.tpchTables.foreach { name =>
      dropRelation(connection, name)
      val path = DuckDbProfile.sqlPath(dir.resolve(s"$name.parquet").toAbsolutePath)
      DuckDbProfile.execute(
        connection,
        s"CREATE VIEW $name AS SELECT * FROM read_parquet('$path')",
      )
    }
    val clickDir = settings.dir.resolve("click")
    Files.createDirectories(clickDir)
    val provided = sys.env.get("PROFILE_HITS_PATH").filter(_.trim.nonEmpty)
    val hitsPath = ProfileCompare.resolveHitsPath(
      provided,
      clickDir.resolve("hits-" + settings.hits.toString + ".parquet"),
      Files.exists(_),
    ) match
      case Right(resolved) => resolved
      case Left(message) => throw new IllegalStateException(message)
    if provided.isEmpty && !Files.exists(hitsPath) then
      System.err.println(s"generating hits rows=${settings.hits}")
      DuckDbProfile.execute(
        connection,
        "COPY (" + DuckDbProfile.hitsSelect(settings.hits) + ") TO '" + DuckDbProfile.sqlPath(
          hitsPath.toAbsolutePath,
        ) +
          "' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED, ROW_GROUP_SIZE 65536)",
      )
    DuckDbProfile.execute(connection, "DROP VIEW IF EXISTS hits")
    DuckDbProfile.execute(
      connection,
      s"CREATE VIEW hits AS SELECT * FROM read_parquet('${DuckDbProfile.sqlPath(hitsPath.toAbsolutePath)}')",
    )
    val sources = DuckDbProfile.tpchTables.map { name =>
      val path = dir.resolve(s"$name.parquet")
      name -> ParquetReader.source(path, DuckDbProfile.schemaOf(connection, path))
    }.toMap + ("hits" -> ParquetReader.source(hitsPath, DuckDbProfile.hitsSchema))
    val rows = DuckDbProfile.runQueries(
      connection,
      DuckDbProfile.selected(settings, blindSql()),
      sources,
      settings,
      "blind",
      budget = loadBudget(),
    )
    DuckDbProfile.report("Blind", rows)
    println(s"blind refused=${rows.count(_.status == "refused")} of ${rows.size}")

  /**
   * Drop `name` when it is a table or a view. DuckDB rejects `DROP TABLE` of a view and
   * `DROP VIEW` of a table, including with `IF EXISTS`. The blind part runs in the same connection
   * as TPC-H, which leaves these names as views, and its own `dbgen` leaves them as tables.
   */
  private[execution] def dropRelation(connection: Connection, name: String): Unit =
    val kind = DuckDbProfile
      .duckRows(
        connection,
        "SELECT COALESCE((SELECT table_type FROM information_schema.tables " +
          s"WHERE table_schema = 'main' AND table_name = '$name'), '')",
      )
      .flatten
      .mkString
    if kind == "VIEW" then DuckDbProfile.execute(connection, s"DROP VIEW IF EXISTS $name")
    else if kind == "BASE TABLE" then
      DuckDbProfile.execute(connection, s"DROP TABLE IF EXISTS $name")

  private def resourceText(name: String): String =
    Option(getClass.getClassLoader.getResourceAsStream(name)).fold(
      throw new IllegalStateException(s"missing resource $name"),
    ) { stream =>
      val reader = new java.io.BufferedReader(
        new java.io.InputStreamReader(stream, java.nio.charset.StandardCharsets.UTF_8),
      )
      try
        val lines = new scala.collection.mutable.ArrayBuffer[String]()
        var line = reader.readLine()
        while line != null do
          lines += line
          line = reader.readLine()
        lines.mkString("\n")
      finally reader.close()
    }

  private def blindSql(): Vector[DuckDbProfile.NamedSql] =
    resourceText("blind-sql/index.txt").split("\n").map(_.trim).filter(_.nonEmpty).toVector.map {
      name =>
        DuckDbProfile.NamedSql(name, resourceText(s"blind-sql/$name.sql"))
    }

  /** `PROFILE_BUDGET=1` loads `blind-budget.txt` (`name limit` per line). */
  /** Re-time a query over its budget twice; fail only when all three ratios are over. */
  def checkBudget(
      connection: Connection,
      query: DuckDbProfile.NamedSql,
      tables: Map[String, com.ewoodbury.scarlet.api.Dataset[com.ewoodbury.scarlet.core.Row]],
      settings: DuckDbProfile.Settings,
      budget: Map[String, Double],
      scarletMs: Double,
      duckMs: Double,
  ): Unit =
    budget.get(query.name).foreach { limit =>
      if scarletMs >= 10.0 && duckMs >= 10.0 && DuckDbProfile.ratio(scarletMs, duckMs) > limit then
        val again = Vector.fill(2) {
          val s = DuckDbProfile.time(0, settings.rounds) { () =>
            DuckDbProfile.consume(com.ewoodbury.scarlet.sql.Sql.run(query.sql, tables))
          }
          val d = DuckDbProfile.time(0, settings.rounds) { () =>
            DuckDbProfile.consumeDuck(connection, query.sql)
          }
          DuckDbProfile.ratio(s, d)
        }
        val all = DuckDbProfile.ratio(scarletMs, duckMs) +: again
        if all.forall(_ > limit) then
          val message =
            s"blind budget $query.name scarlet=${DuckDbProfile.ms(scarletMs)} ms " +
              s"duckdb=${DuckDbProfile.ms(duckMs)} ms ratio=${DuckDbProfile.ms(all.head)} limit=$limit re-runs=${again.map(DuckDbProfile.ms).mkString(",")}"
          println(s"BLIND_BUDGET_FAIL $message")
          DuckDbProfile.blindBudgetFailures.updateAndGet(_ :+ message)
        else
          println(
            s"blind budget re-run passed $query.name ratios=${all.map(DuckDbProfile.ms).mkString(",")}",
          )
    }

  private def loadBudget(): Map[String, Double] =
    if sys.env.get("PROFILE_BUDGET").exists(_.trim == "1") then
      resourceText("blind-budget.txt")
        .split("\n")
        .map(_.trim)
        .filter(_.nonEmpty)
        .filterNot(_.startsWith("#"))
        .flatMap { line =>
          line.split("\\s+").toList match
            case name :: limit :: _ => limit.toDoubleOption.map(name -> _)
            case _ => None
        }
        .toMap
    else Map.empty
