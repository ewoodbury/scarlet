package com.ewoodbury.scarlet.conformance

import java.io.BufferedWriter
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardOpenOption}
import java.sql.{Connection, DriverManager}
import java.util.Locale

import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row, ScarletException}
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.conformance.SqllogicCompare.MatchResult
import com.ewoodbury.scarlet.conformance.SqllogicModel.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * DuckDB sqllogictest conformance runner.
 *
 * Fetch/run:
 * {{{
 * sbt "scarlet-bench/Test/runMain com.ewoodbury.scarlet.conformance.DuckDbConformance \
 *   --out target/sqllogic.tsv --folders select,aggregate,order"
 * }}}
 * With no `--root`, the pinned DuckDB `v2.0.1` corpus is fetched sparsely into
 * `modules/scarlet-bench/target/duckdb-corpus/<commit>` (outside git). Use `--flat` to scan only
 * files directly in each folder (the 1624 selection), `--recursive` (default) to include
 * subfolders, and `--summary` to choose the per-folder summary TSV.
 */
@SuppressWarnings(Array("org.wartremover.warts.All"))
object DuckDbConformance:

  final case class Config(
      corpusRoot: Path,
      repoRoot: Path,
      folders: Vector[String],
      out: Path,
      summaryOut: Option[Path] = None,
      recursive: Boolean = true,
      maxFiles: Int = 0,
      verbose: Boolean = false,
  )

  final case class FolderSummary(
      folder: String,
      files: Int,
      records: Int,
      agrees: Int,
      refused: Int,
      differs: Int,
      skipped: Int,
      harnessErrors: Int,
  )

  def main(args: Array[String]): Unit =
    val parsed = parseArgs(args)
    val roots = SqllogicCorpus.resolve(
      parsed.get("root").map(Paths.get(_)),
      parsed.get("cache").map(Paths.get(_)).getOrElse(SqllogicCorpus.defaultCacheRoot),
      parsed.getOrElse("tag", SqllogicCorpus.DefaultTag),
      parsed.getOrElse("commit", SqllogicCorpus.DefaultCommit),
      parsed.getOrElse("url", SqllogicCorpus.DefaultUrl),
      fetch = !parsed.contains("no-fetch"),
    )
    val out = Paths.get(parsed("out"))
    val folders = parsed("folders").split(",").map(_.trim).filter(_.nonEmpty).toVector
    if folders.isEmpty then
      throw new IllegalArgumentException("--folders needs at least one folder")
    val config = Config(
      roots.corpusRoot,
      roots.repoRoot,
      folders,
      out,
      parsed.get("summary").map(Paths.get(_)),
      recursive = !parsed.contains("flat"),
      maxFiles = parsed.get("max-files").map(_.toInt).getOrElse(0),
      verbose = parsed.contains("verbose"),
    )
    val summaries = run(config)
    summaries.foreach { row =>
      println(
        f"${row.folder}%-20s files=${row.files}%4d records=${row.records}%6d agrees=${row.agrees}%6d " +
          f"refused=${row.refused}%6d differs=${row.differs}%4d skipped=${row.skipped}%6d harness=${row.harnessErrors}%3d",
      )
    }

  private def parseArgs(args: Array[String]): Map[String, String] =
    val knownWithValue = Set(
      "root",
      "cache",
      "tag",
      "commit",
      "url",
      "out",
      "summary",
      "folders",
      "max-files",
    )
    val flags = Set("flat", "recursive", "no-fetch", "verbose")
    val builder = mutable.LinkedHashMap.empty[String, String]
    var i = 0
    while i < args.length do
      val arg = args(i)
      if arg.startsWith("--") then
        val key = arg.stripPrefix("--")
        if flags.contains(key) then
          builder(key) = "true"
          i += 1
        else if knownWithValue.contains(key) then
          if i + 1 >= args.length then
            throw new IllegalArgumentException(s"option --$key needs a value")
          builder(key) = args(i + 1)
          i += 2
        else throw new IllegalArgumentException(s"unknown option --$key")
      else
        val previous = builder.getOrElse("folders", "")
        builder("folders") = if previous.isEmpty then arg else previous + "," + arg
        i += 1
    if !builder.contains("out") then throw new IllegalArgumentException("--out <tsv> is required")
    if !builder.contains("folders") then
      throw new IllegalArgumentException("--folders a,b is required")
    builder.toMap

  def run(config: Config): Vector[FolderSummary] =
    val saved = EngineConfig.get
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    val logger = java.util.logging.Logger.getLogger("com.ewoodbury.scarlet.runtime.ScarletLogger")
    val oldLevel = logger.getLevel
    logger.setLevel(java.util.logging.Level.OFF)
    EngineConfig.set(saved.copy(threadPoolSize = 4, columnarExecution = true))
    val parent = config.out.toAbsolutePath.getParent
    if parent != null then Files.createDirectories(parent)
    val summaryPath = config.summaryOut.getOrElse(
      config.out.resolveSibling(config.out.getFileName.toString + ".summary.tsv"),
    )
    if summaryPath.toAbsolutePath.getParent != null then
      Files.createDirectories(summaryPath.toAbsolutePath.getParent)
    val writer = Files.newBufferedWriter(
      config.out,
      StandardCharsets.UTF_8,
      StandardOpenOption.CREATE,
      StandardOpenOption.TRUNCATE_EXISTING,
      StandardOpenOption.WRITE,
    )
    try
      val summaries = config.folders.map { folder =>
        val files = discover(config, folder)
        val stats = new FolderStats(folder)
        files.foreach { case (file, display) =>
          stats.files += 1
          if config.verbose then println(s"[$folder] ${display}")
          new FileRun(config, folder, file, display, writer, stats).run()
        }
        stats.summary
      }
      val summaryWriter = Files.newBufferedWriter(
        summaryPath,
        StandardCharsets.UTF_8,
        StandardOpenOption.CREATE,
        StandardOpenOption.TRUNCATE_EXISTING,
        StandardOpenOption.WRITE,
      )
      try
        summaryWriter.write(
          "folder\tfiles\trecords\tagrees\trefused\tdiffers\tskipped\tharness-error\n",
        )
        summaries.foreach { row =>
          summaryWriter.write(
            s"${row.folder}\t${row.files}\t${row.records}\t${row.agrees}\t${row.refused}\t" +
              s"${row.differs}\t${row.skipped}\t${row.harnessErrors}\n",
          )
        }
      finally summaryWriter.close()
      summaries
    finally
      writer.close()
      EngineConfig.set(saved)
      logger.setLevel(oldLevel)

  private def discover(config: Config, folder: String): Vector[(Path, String)] =
    val base = config.corpusRoot.resolve(folder)
    if Files.isRegularFile(base) then Vector((base, base.getFileName.toString))
    else if !Files.isDirectory(base) then
      throw new IllegalArgumentException(s"folder not found under ${config.corpusRoot}: $folder")
    else
      val stream = if config.recursive then Files.walk(base) else Files.list(base)
      val paths =
        try
          stream
            .iterator()
            .asScala
            .toVector
            .filter(path =>
              Files.isRegularFile(path) && path.getFileName.toString.endsWith(".test"),
            )
            .sortBy(_.toString)
        finally stream.close()
      val selected =
        if config.maxFiles > 0 then paths.take(config.maxFiles)
        else paths
      selected.map { path =>
        val display =
          if config.recursive then base.relativize(path).toString.replace('\\', '/')
          else path.getFileName.toString
        (path, display)
      }

  private final class FolderStats(val folder: String):
    var files = 0
    var records = 0
    var agrees = 0
    var refused = 0
    var differs = 0
    var skipped = 0
    var harnessErrors = 0

    def add(status: String): Unit =
      records += 1
      status match
        case "agrees" => agrees += 1
        case "refused" => refused += 1
        case "differs" => differs += 1
        case "skipped" => skipped += 1
        case "harness-error" => harnessErrors += 1
        case _ => harnessErrors += 1

    def summary: FolderSummary =
      FolderSummary(folder, files, records, agrees, refused, differs, skipped, harnessErrors)

  private final class FileRun(
      config: Config,
      folder: String,
      file: Path,
      display: String,
      writer: BufferedWriter,
      stats: FolderStats,
  ):
    private val connection: Connection = DriverManager.getConnection("jdbc:duckdb:")
    private val session = new DuckDbSession(connection)
    private val labels = mutable.LinkedHashMap.empty[String, String]
    private val fileEnv = mutable.LinkedHashMap.empty[String, String]
    private val skipStack = mutable.ArrayBuffer.empty[String]
    private val scratchDir = Files.createTempDirectory("scarlet-conformance-")
    private var fileSkip: Option[String] = None
    private var halted = false
    private var recordNo = 0
    private var hashThreshold = 0
    private val originalSqlite = display.contains("test/sqlite/select") ||
      file.toString.contains("third_party/sqllogictest")
    private val semanticDefaults = Map(
      "default_null_order" -> "nulls_last",
      "default_order" -> "ascending",
      "order_by_non_integer_literal" -> "false",
      "default_collation" -> "",
      "timezone" -> "etc/utc",
      "calendar" -> "gregorian",
      "integer_division" -> "false",
    )
    private val semanticValues = mutable.LinkedHashMap.from(semanticDefaults)

    def run(): Unit =
      try
        val nodes = SqllogicParser.parseFile(file, config.corpusRoot, config.repoRoot)
        executeNodes(nodes, Map.empty, None)
      catch
        case NonFatal(error) =>
          emit("file", "harness-error", errorText(error))
      finally
        try connection.close()
        catch case _: Throwable => ()
        try deleteTree(scratchDir)
        catch case _: Throwable => ()

    private def emit(kind: String, status: String, detail: String): Unit =
      recordNo += 1
      stats.add(status)
      writer.write(
        s"$folder\t$display\t$recordNo\t$kind\t$status\t${cleanDetail(detail)}\n",
      )

    private def cleanDetail(detail: String): String =
      val clean = detail.replace("\t", " ").replace("\r", " ").replace("\n", " ")
      if clean.length <= 240 then clean else clean.take(237) + "..."

    private def errorText(error: Throwable): String =
      val name = error.getClass.getSimpleName
      val message = String.valueOf(error.getMessage).replace("\n", " ").replace("\t", " ")
      if message.startsWith(name + ":") then message else s"$name: $message"

    private def substitute(text: String, loopVars: Map[String, String]): String =
      var out = text
      fileEnv.foreach { (name, value) =>
        out = out.replace("${" + name + "}", value).replace("{" + name + "}", value)
      }
      loopVars.foreach { (name, value) =>
        out = out.replace("${" + name + "}", value).replace("{" + name + "}", value)
      }
      out = out
        .replace("{TEST_DIR}", scratchDir.toString)
        .replace("__TEST_DIR__", scratchDir.toString)
        .replace("{BUILD_DIRECTORY}", scratchDir.toString)
        .replace("__BUILD_DIRECTORY__", scratchDir.toString)
      out

    private def executeNodes(
        nodes: Vector[Node],
        loopVars: Map[String, String],
        inheritedSkip: Option[String],
    ): Boolean =
      var continueLoop = false
      var index = 0
      while index < nodes.length && !continueLoop && !halted do
        val node = nodes(index)
        node match
          case TestNode(block) =>
            val skipReason =
              inheritedSkip
                .orElse(fileSkip)
                .orElse(if skipStack.nonEmpty then Some("mode skip " + skipStack.last) else None)
            skipReason match
              case Some(reason) => emit(block.kind, "skipped", reason)
              case None =>
                evaluateConditions(block.conditions, loopVars) match
                  case Some(reason) => emit(block.kind, "skipped", reason)
                  case None =>
                    try executeBlock(block, loopVars)
                    catch
                      case NonFatal(error) =>
                        emit(block.kind, "harness-error", errorText(error))
          case DirectiveNode(name, args, conditions, _) =>
            if inheritedSkip.isEmpty && fileSkip.isEmpty then
              if name == "continue" then continueLoop = true
              else if name == "mode" then handleMode(args)
              else if skipStack.isEmpty then
                evaluateConditions(conditions, loopVars) match
                  case Some(_) => ()
                  case None => handleDirective(name, args, loopVars)
              else ()
          case loop: LoopNode =>
            val skipReason =
              inheritedSkip
                .orElse(fileSkip)
                .orElse(if skipStack.nonEmpty then Some("mode skip " + skipStack.last) else None)
            val bodySkip =
              skipReason.orElse(
                if inheritedSkip.isEmpty then evaluateConditions(loop.conditions, loopVars)
                else None,
              )
            expandLoop(loop, loopVars, bodySkip)
        index += 1
      continueLoop

    private def expandLoop(
        loop: LoopNode,
        loopVars: Map[String, String],
        inheritedSkip: Option[String],
    ): Unit =
      val values =
        if loop.tokens.nonEmpty then expandForEach(loop.tokens, loopVars)
        else (loop.start until loop.end).map(_.toString).toVector
      val names = loop.iterator.split(",", -1).map(_.trim).toVector
      values.foreach { token =>
        val replacements =
          if names.length > 1 then token.split(",", -1).map(_.trim).toVector
          else Vector(token)
        if replacements.length == names.length then
          val next = loopVars ++ names.zip(replacements).map { (name, value) =>
            name -> substitute(value, loopVars)
          }
          val _ = executeNodes(loop.body, next, inheritedSkip)
      }

    private def expandForEach(
        tokens: Vector[String],
        loopVars: Map[String, String],
    ): Vector[String] =
      val out = mutable.ArrayBuffer.empty[String]
      tokens.foreach { rawToken =>
        val token = substitute(rawToken, loopVars)
        val lowered = token.toLowerCase(Locale.ROOT)
        lowered match
          case "<signed>" =>
            out ++= Vector("tinyint", "smallint", "integer", "bigint", "hugeint")
          case "<unsigned>" =>
            out ++= Vector("utinyint", "usmallint", "uinteger", "ubigint", "uhugeint")
          case "<integral>" =>
            out ++= Vector("tinyint", "smallint", "integer", "bigint", "hugeint")
            out ++= Vector("utinyint", "usmallint", "uinteger", "ubigint", "uhugeint")
          case "<numeric>" =>
            out ++= Vector("tinyint", "smallint", "integer", "bigint", "hugeint")
            out ++= Vector("utinyint", "usmallint", "uinteger", "ubigint", "uhugeint")
            out ++= Vector("float", "double")
          case "<alltypes>" =>
            out ++= Vector("tinyint", "smallint", "integer", "bigint", "hugeint")
            out ++= Vector("utinyint", "usmallint", "uinteger", "ubigint", "uhugeint")
            out ++= Vector("float", "double", "bool", "interval", "varchar")
          case "<compression>" =>
            out ++= Vector(
              "none",
              "uncompressed",
              "rle",
              "bitpacking",
              "dictionary",
              "fsst",
              "dict_fsst",
              "alp",
              "alprd",
            )
          case "<all_types_column>" =>
            out ++= AllTypeColumns
          case other if other.startsWith("!") =>
            val item = token.drop(1)
            val at = out.indexOf(item)
            if at >= 0 then out.remove(at) else out += token
          case other if other.startsWith("<variable:") && other.endsWith(">") =>
            val variable = token.substring("<variable:".length, token.length - 1)
            val name = variable.split(":", -1).last
            fileEnv.get(name).foreach(value => out ++= value.split(",", -1).toVector)
          case _ => out += token
      }
      out.toVector

    private val AllTypeColumns = Vector(
      "bool",
      "tinyint",
      "smallint",
      "int",
      "bigint",
      "hugeint",
      "utinyint",
      "usmallint",
      "uint",
      "ubigint",
      "uhugeint",
      "date",
      "time",
      "timestamp",
      "timestamp_s",
      "timestamp_ms",
      "timestamp_ns",
      "time_tz",
      "timestamp_tz",
      "float",
      "double",
      "dec_4_1",
      "dec_9_4",
      "dec_18_6",
      "dec38_10",
      "uuid",
      "interval",
      "varchar",
      "blob",
      "bit",
      "small_enum",
      "medium_enum",
      "large_enum",
      "int_array",
      "double_array",
      "date_array",
      "timestamp_array",
      "timestamptz_array",
      "varchar_array",
      "nested_int_array",
      "struct",
      "struct_of_arrays",
      "array_of_structs",
      "map",
      "union",
      "fixed_int_array",
      "fixed_varchar_array",
      "fixed_nested_int_array",
      "fixed_nested_varchar_array",
      "fixed_struct_array",
      "struct_of_fixed_array",
      "fixed_array_of_int_list",
      "list_of_fixed_int_array",
    )

    private def handleMode(args: Vector[String]): Unit =
      args.headOption.map(_.toLowerCase(Locale.ROOT)) match
        case Some("skip") =>
          val reason = if args.size > 1 then args.drop(1).mkString(" ") else "unspecified"
          skipStack += reason
        case Some("unskip") => if skipStack.nonEmpty then skipStack.remove(skipStack.length - 1)
        case _ => ()

    private def handleDirective(
        name: String,
        args: Vector[String],
        loopVars: Map[String, String],
    ): Unit =
      name match
        case "require" =>
          if args.isEmpty || !requirePresent(args) then
            fileSkip = Some("require " + args.headOption.getOrElse(""))
        case "require-env" | "require-env-not" =>
          checkRequireEnv(name, args)
        case "test-env" =>
          if args.size >= 2 then
            val envName = args(0)
            val fallback = substitute(args.drop(1).mkString(" "), loopVars)
            fileEnv(envName) = sys.env.getOrElse(envName, fallback)
        case "set" =>
          args.headOption match
            case Some("variable") if args.size >= 3 =>
              val envName = args(1)
              fileEnv(envName) = substitute(args.drop(2).mkString(" "), loopVars)
            case Some("seed") if args.size >= 2 =>
              val seed = args(1)
              val _ = session.execute(s"SELECT setseed($seed)")
              session.markDirty()
            case _ => ()
        case "hash-threshold" =>
          hashThreshold = args.headOption.flatMap(_.toIntOption).getOrElse(0)
        case "halt" => halted = true
        case "reset" =>
          if args.headOption.exists(_.equalsIgnoreCase("label")) && args.size >= 2 then
            labels.remove(args(1))
        case "restart" | "reconnect" | "load" | "unzip" =>
          fileSkip = Some("directive " + name)
        case "sleep" | "tags" | "continue" | "debug" => ()
        case "include-missing" =>
          emit("file", "harness-error", s"missing include ${args.headOption.getOrElse("")}")
          fileSkip = Some("missing include")
        case "parse-error" =>
          emit("file", "harness-error", args.mkString(" "))
          fileSkip = Some("parse error")
        case "unexpected-endloop" => ()
        case _ => ()

    private def checkRequireEnv(name: String, args: Vector[String]): Unit =
      if args.nonEmpty then
        val envName = args(0)
        val actual = fileEnv.get(envName).orElse(sys.env.get(envName))
        val exclude = name == "require-env-not"
        val skip =
          if exclude then
            if args.size == 1 then actual.isDefined
            else actual.exists(value => args.drop(1).contains(value))
          else if actual.isEmpty then true
          else if args.size == 1 then false
          else !actual.exists(value => args.drop(1).contains(value))
        if skip then fileSkip = Some(s"$name ${args.mkString(" ")}")

    private def requirePresent(args: Vector[String]): Boolean =
      val feature = args.headOption.map(_.toLowerCase(Locale.ROOT)).getOrElse("")
      val os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT)
      feature match
        case "notwindows" => !os.contains("win")
        case "windows" => os.contains("win")
        case "notmingw" => true
        case "mingw" => false
        case "linux" => os.contains("linux") || os.contains("nix")
        case "notmusl" => true
        case "64bit" => true
        case "longdouble" => true
        case "strinline" => true
        case "nothreadsan" => true
        case "noforcestorage" | "no_force_storage" | "no_latest_storage" |
            "no_alternative_verify" | "skip_reload" | "no_vector_verification" =>
          true
        case "allow_unsigned_extensions" => true
        case "parquet" | "json" | "icu" | "core_functions" => true
        case "vector_size" =>
          args.lift(1).flatMap(_.toIntOption).exists(_ <= 2048)
        case "exact_vector_size" => args.lift(1).flatMap(_.toIntOption).contains(2048)
        case "block_size" => args.lift(1).flatMap(_.toIntOption).contains(262144)
        case "ram" | "disk_space" => true
        case "no_extension_autoloading" => true
        case "vacuum_rebuild_indexes" => true
        case _ => false

    private def evaluateConditions(
        conditions: Vector[Condition],
        loopVars: Map[String, String],
    ): Option[String] =
      var result = Option.empty[String]
      var i = 0
      while i < conditions.length && result.isEmpty do
        result = evaluateCondition(conditions(i), loopVars)
        i += 1
      result

    private def evaluateCondition(
        condition: Condition,
        loopVars: Map[String, String],
    ): Option[String] =
      val text = substitute(condition.text, loopVars).trim
      val terms = text.split("&&").toVector.map(_.trim).filter(_.nonEmpty)
      val label = if condition.skipIf then "skipif" else "onlyif"
      if terms.isEmpty then None
      else
        val hasOperator = terms.exists(term => findOperator(term).isDefined)
        if !hasOperator && terms.size == 1 then
          val system = terms.head.toLowerCase(Locale.ROOT)
          val ourSystem = system == "duckdb" ||
            (originalSqlite && system == "postgresql")
          val skip = ourSystem == condition.skipIf
          if skip then Some(s"$label $system") else None
        else
          var allHolds = true
          var malformed = false
          var i = 0
          while i < terms.length && !malformed do
            findOperator(terms(i)) match
              case None => malformed = true
              case Some((operator, at)) =>
                val term = terms(i)
                val key = term.substring(0, at).trim
                val value = substitute(term.substring(at + operator.length).trim, loopVars)
                loopVars.get(key) match
                  case None => malformed = true
                  case Some(actual) =>
                    val holds = compareCondition(operator, actual, value)
                    if !holds then allHolds = false
            i += 1
          if malformed then Some(s"$label ${condition.text}")
          else
            val skip = if condition.skipIf then allHolds else !allHolds
            if skip then Some(s"$label ${condition.text}") else None

    private def findOperator(term: String): Option[(String, Int)] =
      val operators = Vector("<>", ">=", "<=", ">", "<", "=")
      operators.iterator
        .flatMap(operator =>
          val at = term.indexOf(operator)
          if at >= 0 then Some((operator, at)) else None,
        )
        .toVector
        .sortBy((operator, at) => (at, -operator.length))
        .headOption

    private def compareCondition(operator: String, actual: String, value: String): Boolean =
      operator match
        case "=" => actual == value
        case "<>" => actual != value
        case ">" | ">=" | "<" | "<=" =>
          (actual.toLongOption, value.toLongOption) match
            case (Some(left), Some(right)) =>
              operator match
                case ">" => left > right
                case ">=" => left >= right
                case "<" => left < right
                case "<=" => left <= right
                case _ => false
            case _ => false
        case _ => false

    private def executeBlock(block: TestBlock, loopVars: Map[String, String]): Unit =
      block.connection match
        case Some(connection) if connection.nonEmpty && connection != "default" =>
          emit(block.kind, "skipped", s"named connection $connection")
        case _ =>
          val sql = substitute(block.sql, loopVars)
          if block.kind == "statement" then executeStatement(block, sql)
          else executeQuery(block, sql, loopVars)

    private def executeStatement(
        block: TestBlock,
        sql: String,
    ): Unit =
      val expect = block.expect
      if expect == "debug" || expect == "debug_skip" then
        val _ = session.execute(sql)
        session.markDirty()
        emit("statement", "skipped", "debug statement")
      else if expect == "ok" || expect == "error" || expect == "maybe" then
        val category =
          if firstKeyword(sql) == "WITH" && modifiesData(sql) then Some("needs write support")
          else writeCategory(sql)
        category match
          case Some(reason) =>
            val duckErr = session.execute(sql)
            session.markDirty()
            if duckErr.isEmpty && reason == "session setting" then updateSessionSetting(sql)
            if expect == "ok" && duckErr.isDefined then
              emit("statement", "skipped", s"DuckDB error: ${duckErr.get}")
            else if expect == "error" && duckErr.isEmpty then
              emit("statement", "differs", "expected error; DuckDB succeeded")
            else emit("statement", "skipped", reason)
          case None =>
            val duckErr = session.execute(sql)
            if duckErr.isDefined then
              if expect == "error" || expect == "maybe" then
                try
                  session.ensureSynced()
                  val _ = Sql.run(sql, session.tables)
                  if expect == "error" then
                    emit("statement", "differs", "expected error; Scarlet succeeded")
                  else emit("statement", "differs", "DuckDB errored; Scarlet succeeded")
                catch
                  case NonFatal(error) =>
                    if isNamed(error) then
                      emit("statement", "agrees", s"both error: ${errorText(error)}")
                    else emit("statement", "harness-error", errorText(error))
              else emit("statement", "skipped", s"DuckDB error: ${duckErr.get}")
            else
              session.ensureSynced()
              try
                val _ = Sql.run(sql, session.tables)
                if expect == "error" then
                  emit("statement", "differs", "expected error; Scarlet succeeded")
                else emit("statement", "agrees", "")
              catch
                case NonFatal(error) =>
                  if isNamed(error) then
                    if expect == "error" then
                      emit("statement", "agrees", s"both error: ${errorText(error)}")
                    else emit("statement", "refused", errorText(error))
                  else emit("statement", "harness-error", errorText(error))
      else emit("statement", "skipped", s"statement ${expect}")

    private def executeQuery(
        block: TestBlock,
        sql: String,
        loopVars: Map[String, String],
    ): Unit =
      val writeReason =
        if modifiesData(sql) then Some("needs write support") else writeCategory(sql)
      writeReason match
        case Some(reason) =>
          val duckErr = session.execute(sql)
          session.markDirty()
          duckErr match
            case Some(error) => emit("query", "skipped", s"DuckDB error: $error")
            case None => emit("query", "skipped", reason)
        case None =>
          val activeSettings = semanticValues.collect {
            case (name, value) if semanticDefaults.get(name).exists(_ != value) => name
          }.toVector
          if activeSettings.nonEmpty then
            emit("query", "skipped", s"session setting ${activeSettings.mkString(",")}")
          else executeReadQuery(block, sql, loopVars)

    private def executeReadQuery(
        block: TestBlock,
        sql: String,
        loopVars: Map[String, String],
    ): Unit =
      val duckErr = session.execute(sql)
      if duckErr.isDefined then emit("query", "skipped", s"DuckDB error: ${duckErr.get}")
      else
        try session.ensureSynced()
        catch
          case NonFatal(error) =>
            emit("query", "harness-error", s"sync failed: ${errorText(error)}")
            return
        unsupportedTableIn(sql) match
          case Some((table, error)) =>
            emit("query", "skipped", s"unsupported table $table: $error")
          case None =>
            try
              val rows = runScarlet(sql)
              val substituted = (text: String) => substitute(text, loopVars)
              SqllogicCompare.compare(
                block,
                rows,
                labels,
                substituted,
                hashThreshold,
              ) match
                case MatchResult.Agrees => emit("query", "agrees", "")
                case MatchResult.Differs(detail) => emit("query", "differs", detail)
                case MatchResult.Skipped(reason) => emit("query", "skipped", reason)
            catch
              case NonFatal(error) =>
                if isNamed(error) then emit("query", "refused", errorText(error))
                else emit("query", "harness-error", errorText(error))

    private def updateSessionSetting(sql: String): Unit =
      val trimmed = sql.stripLeading().stripSuffix(";").trim
      val upper = trimmed.toUpperCase(Locale.ROOT)
      val (name, rawValue) =
        if upper.startsWith("SET ") then
          parseSetting(trimmed.drop(4), "=") match
            case Some(found) => found
            case None => ("", "")
        else if upper.startsWith("PRAGMA ") then
          parseSetting(trimmed.drop(7), "=") match
            case Some(found) => found
            case None => ("", "")
        else ("", "")
      val key = name.toLowerCase(Locale.ROOT)
      if semanticDefaults.contains(key) then
        val value = normalizeSettingValue(rawValue)
        semanticValues(key) = value

    private def parseSetting(text: String, separator: String): Option[(String, String)] =
      val body = text.trim
      if body.isEmpty then None
      else
        val nameEnd = body.indexWhere(ch => !(ch.isLetterOrDigit || ch == '_'))
        if nameEnd <= 0 then None
        else
          val name = body.substring(0, nameEnd)
          var rest = body.substring(nameEnd).trim
          if rest.startsWith(separator) then rest = rest.drop(separator.length).trim
          else if rest.toUpperCase(Locale.ROOT).startsWith("TO ") then rest = rest.drop(3).trim
          if rest.isEmpty then Some((name, ""))
          else Some((name, rest.split("\\s+").head))

    private def normalizeSettingValue(raw: String): String =
      val unquoted =
        if raw.length >= 2 && raw.startsWith("'") && raw.endsWith("'") then
          raw.substring(1, raw.length - 1)
        else if raw.length >= 2 && raw.startsWith("\"") && raw.endsWith("\"") then
          raw.substring(1, raw.length - 1)
        else raw
      val lower = unquoted.trim.toLowerCase(Locale.ROOT)
      lower match
        case "desc" => "descending"
        case "asc" => "ascending"
        case "nulls_first" => "nulls_first"
        case "nulls_last" => "nulls_last"
        case other => other

    private def runScarlet(sql: String): Vector[Row] =
      Sql.run(sql, session.tables) match
        case QueryResult.Rows(dataset) => dataset.collect().toVector
        case QueryResult.Value(value, _) =>
          val fields = Vector(ColumnField("result", ColumnKind.Int64))
          val cell = value match
            case Some(number: Number) => Cell.Int64(number.longValue)
            case Some(other) => Cell.Int64(other.toString.toLongOption.getOrElse(0L))
            case None => Cell.Null
          Vector(Row(fields, Vector(cell)))

    private def unsupportedTableIn(sql: String): Option[(String, String)] =
      if session.syncErrors.isEmpty then None
      else
        val lower = sql.toLowerCase(Locale.ROOT)
        session.syncErrors.find { (table, _) =>
          val last = table.split('.').last.toLowerCase(Locale.ROOT)
          last.nonEmpty && lower.contains(last)
        }

    private def isNamed(error: Throwable): Boolean = error match
      case _: ScarletException => true
      case _ => false

    private def writeCategory(sql: String): Option[String] =
      val keyword = firstKeyword(sql)
      keyword match
        case "CREATE" | "DROP" | "ALTER" | "INSERT" | "UPDATE" | "DELETE" | "TRUNCATE" | "MERGE" |
            "COPY" | "ATTACH" | "DETACH" | "IMPORT" | "EXPORT" | "VACUUM" | "CHECKPOINT" |
            "CALL" =>
          Some("needs write support")
        case "SET" | "RESET" | "PRAGMA" | "LOAD" | "INSTALL" | "USE" | "BEGIN" | "START" |
            "COMMIT" | "ROLLBACK" | "END" | "PREPARE" | "EXECUTE" | "DEALLOCATE" | "ANALYZE" |
            "COMMENT" | "GRANT" | "REVOKE" =>
          Some("session setting")
        case _ => None

    private def firstKeyword(sql: String): String =
      val stripped = stripLeadingComments(sql).dropWhile(ch => ch.isWhitespace || ch == '(')
      stripped.takeWhile(ch => ch.isLetter || ch == '_').toUpperCase(Locale.ROOT)

    private def stripLeadingComments(sql: String): String =
      var text = sql.stripLeading()
      var changed = true
      while changed && text.nonEmpty do
        changed = false
        if text.startsWith("--") then
          val end = text.indexOf('\n')
          text = if end < 0 then "" else text.substring(end + 1).stripLeading()
          changed = true
        else if text.startsWith("/*") then
          val end = text.indexOf("*/")
          text = if end < 0 then "" else text.substring(end + 2).stripLeading()
          changed = true
      text

    private def modifiesData(sql: String): Boolean =
      val keyword = firstKeyword(sql)
      val writeKeywords = Set(
        "INSERT",
        "UPDATE",
        "DELETE",
        "MERGE",
        "CREATE",
        "DROP",
        "ALTER",
        "TRUNCATE",
        "COPY",
      )
      if writeKeywords.contains(keyword) then true
      else
        val stripped = stripQuoted(sql).toUpperCase(Locale.ROOT)
        if keyword == "WITH" || keyword == "EXPLAIN" then
          val pattern = "(?i)\\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|TRUNCATE|COPY)\\b"
          pattern.r.findFirstIn(stripped).isDefined
        else false

    private def stripQuoted(sql: String): String =
      val out = new StringBuilder(sql.length)
      var i = 0
      while i < sql.length do
        val ch = sql.charAt(i)
        if ch == '\'' then
          i += 1
          var done = false
          while i < sql.length && !done do
            if sql.charAt(i) == '\'' then
              if i + 1 < sql.length && sql.charAt(i + 1) == '\'' then i += 2
              else
                i += 1
                done = true
            else i += 1
          out.append(' ')
        else
          out.append(ch)
          i += 1
      out.result()

  private def deleteTree(path: Path): Unit =
    if Files.exists(path) then
      val walk = Files.walk(path)
      try
        walk
          .iterator()
          .asScala
          .toVector
          .sortBy(_.getNameCount)
          .reverse
          .foreach(item => Files.deleteIfExists(item))
      finally walk.close()

end DuckDbConformance
