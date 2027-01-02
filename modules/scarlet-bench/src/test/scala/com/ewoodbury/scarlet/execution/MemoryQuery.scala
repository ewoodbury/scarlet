package com.ewoodbury.scarlet.execution

import java.math.BigDecimal
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.LocalDate

import scala.jdk.CollectionConverters.*

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.core.MemoryLimitExceededException
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.LocalTaskScheduler
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}
import com.ewoodbury.scarlet.core.internal.{EngineConfig, SpillBudget}

/**
 * One TPC-H query for the memory comparison.
 *
 * The process is the whole measurement: spill and the memory pool are set here, the query text is
 * read as DuckDB wrote it, and every result row is written to the CSV file before the process
 * exits. DuckDB is not started. `spillEnabled` stays false unless `SCARLET_SPILL=1`.
 *
 * CSV matches `memory-compare.py`: a null is `\N`, every other field is quoted, and a quote inside
 * a field is doubled.
 */
object MemoryQuery:

  private val defaultTables: Vector[String] = Vector(
    "customer",
    "lineitem",
    "nation",
    "orders",
    "part",
    "partsupp",
    "region",
    "supplier",
  )

  /** MEMORY_TABLES overrides the TPC-H table list, e.g. `hits` for ClickBench. */
  private def tables: Vector[String] =
    sys.env.get("MEMORY_TABLES").filter(_.trim.nonEmpty) match
      case Some(names) => names.split(",").map(_.trim).filter(_.nonEmpty).toVector
      case None => defaultTables

  def main(args: Array[String]): Unit =
    val savedConf = EngineConfig.get
    val savedRuntime = ScarletRuntime.get
    val threads = envInt("SCARLET_THREADS", 8)
    val scheduler = new LocalTaskScheduler(threads)
    try
      configure(savedConf, threads)
      ScarletRuntime.set(savedRuntime.copy(scheduler = scheduler))
      run()
    finally
      try scheduler.shutdown()
      finally
        EngineConfig.set(savedConf)
        ScarletRuntime.set(savedRuntime)

  private def configure(saved: EngineConfig, threads: Int): Unit =
    val spill = envText("SCARLET_SPILL", "0") == "1"
    val directory = envText("SCARLET_SPILL_DIR", "")
    if directory.isEmpty then fail("set SCARLET_SPILL_DIR")
    val budget = if spill then poolBytes() else saved.spillBudgetBytes
    val cap = if spill then envLong("SCARLET_SPILL_CAP") else saved.spillMaxBytes
    // SF100 names the per-store cap. The shared cap stays SCARLET_SPILL_CAP.
    // Other measurements keep today's single cap.
    val storeText = if spill then envText("SCARLET_SPILL_STORE_BYTES", "") else ""
    val perStore =
      if storeText.nonEmpty then java.lang.Long.parseLong(storeText) else cap
    val maxFiles =
      if storeText.nonEmpty then envInt("SCARLET_SPILL_FILES", saved.spillMaxFiles)
      else saved.spillMaxFiles
    val fanIn =
      if storeText.nonEmpty then envInt("SCARLET_SPILL_FAN_IN", saved.spillFanIn)
      else saved.spillFanIn
    val shared =
      if storeText.nonEmpty then Some(new SpillBudget(cap)) else saved.spillBudget
    if storeText.nonEmpty then
      println(
        "LIMITS files=" + maxFiles + " store=" + perStore + " shared=" + cap + " fan_in=" + fanIn,
      )
    EngineConfig.set(
      saved.copy(
        threadPoolSize = threads,
        defaultPartitions = threads,
        spillEnabled = spill,
        spillDirectory = directory,
        spillBudgetBytes = budget,
        spillMaxBytes = perStore,
        spillMaxFiles = maxFiles,
        spillFanIn = fanIn,
        spillBudget = shared,
      ),
    )

  /** The pool is this share of the heap, the same figure `scarlet.memory.limit` uses. */
  private def poolBytes(): Long =
    val pct = envInt("SCARLET_POOL_PCT", 0)
    if pct <= 0 || pct > 100 then fail(s"SCARLET_POOL_PCT must be 1 to 100, got $pct")
    val heap = Runtime.getRuntime.maxMemory
    val bytes = BigInt(heap) * BigInt(pct) / 100
    if bytes <= 0 || bytes > BigInt(heap) then fail(s"pool of $pct% is $bytes")
    bytes.toLong

  private def run(): Unit =
    val sql = Files.readString(Paths.get(env("MEMORY_SQL")), StandardCharsets.UTF_8)
    val rowsPath = Paths.get(env("MEMORY_ROWS"))
    val schema = loadSchema(Paths.get(env("MEMORY_SCHEMA")))
    val dir = Paths.get(env("PROFILE_DIR"))
    val sources = tables.map { name =>
      val fields = schema.getOrElse(name, Vector.empty[ColumnField])
      if fields.isEmpty then fail(s"schema has no columns for $name")
      val path = dir.resolve(s"$name.parquet")
      if !Files.isRegularFile(path) then fail(s"missing $path")
      name -> Dataset.fromSource(ParquetReader.source(path, fields))
    }.toMap
    val repeats = envInt("SCARLET_WARM_RUNS", 1)
    try
      val count = repeat(sql, sources, rowsPath, repeats, 0)
      println("OUTCOME ok")
      println(s"ROWS $count")
    catch
      case refused: MemoryLimitExceededException =>
        println("OUTCOME refused")
        println("ERROR " + refused.getClass.getName + ": " + messageOf(refused))
        refused.printStackTrace(System.err)
        sys.exit(2)
      case error: OutOfMemoryError =>
        println("OUTCOME out of memory")
        println("ERROR " + error.getClass.getName + ": " + messageOf(error))
        error.printStackTrace(System.err)
        sys.exit(1)
      case error: Exception =>
        println("OUTCOME error")
        println("ERROR " + error.getClass.getName + ": " + messageOf(error))
        error.printStackTrace(System.err)
        sys.exit(1)

  /** One process, `left` executions. Each prints its own QUERY_S. The file keeps the last rows. */
  private def repeat(
      sql: String,
      sources: Map[String, Dataset[Row]],
      rowsPath: Path,
      left: Int,
      last: Int,
  ): Int =
    if left <= 0 then last
    else
      val started = System.nanoTime()
      val count = write(Sql.run(sql, sources), rowsPath)
      val seconds = (System.nanoTime() - started).toDouble / 1.0e9
      val shown = java.lang.String.format(java.util.Locale.ROOT, "%.6f", Double.box(seconds))
      println("QUERY_S " + shown)
      repeat(sql, sources, rowsPath, left - 1, count)

  private def write(result: QueryResult, path: Path): Int =
    val writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8)
    try
      result match
        case QueryResult.Rows(found) =>
          found.collect().foldLeft(0) { (count, row) =>
            writer.write(csv(row.cells))
            writer.newLine()
            count + 1
          }
        case QueryResult.Value(value, _) =>
          val cell = value match
            case Some(number) => Cell.Int64(number)
            case None => Cell.Null
          writer.write(csv(Vector(cell)))
          writer.newLine()
          1
    finally writer.close()

  private def csv(cells: Vector[Cell]): String =
    cells.map(field).mkString(",")

  private def field(cell: Cell): String = cell match
    case Cell.Null => "\\N"
    case other => "\"" + text(other).replace("\"", "\"\"") + "\""

  private def text(cell: Cell): String = cell match
    case Cell.Null => ""
    case Cell.Int32(value) => value.toString
    case Cell.Int64(value) => value.toString
    case Cell.Float64(value) => value.toString
    case Cell.Float32(value) => value.toString
    case Cell.Bool(value) => value.toString
    case Cell.Utf8(value) => value
    case Cell.Decimal(_, scale, value) => new BigDecimal(value).movePointLeft(scale).toPlainString
    case Cell.WideDecimal(_, scale, value) => new BigDecimal(value, scale).toPlainString
    case Cell.Date(days) => LocalDate.ofEpochDay(days.toLong).toString
    case Cell.Timestamp(micros) => micros.toString
    case Cell.Time(micros) => micros.toString
    case Cell.Binary(_) => "binary"
    case Cell.Uuid(msb, lsb) => s"$msb:$lsb"
    case _: Cell.Struct | _: Cell.List | _: Cell.Map =>
      throw new IllegalStateException("no benchmark query gives a struct, list or map")

  private def loadSchema(path: Path): Map[String, Vector[ColumnField]] =
    val parsed =
      Files.readAllLines(path, StandardCharsets.UTF_8).asScala.toVector.flatMap(parseSchema)
    tables.map { name =>
      name -> parsed.collect { case (table, field) if table == name => field }
    }.toMap

  private def parseSchema(line: String): Option[(String, ColumnField)] =
    val trimmed = line.trim
    if trimmed.isEmpty || trimmed.startsWith("#") then None
    else
      val parts = trimmed.split("\t", -1).toVector
      parts match
        case Vector(table, column, kind) =>
          Some((table, ColumnField(column, kindOf(kind))))
        case _ => fail(s"bad schema line: $trimmed")

  private def kindOf(text: String): ColumnKind =
    val decimal = """Decimal\((\d+), (\d+)\)""".r
    text match
      case "Int32" => ColumnKind.Int32
      case "Int64" => ColumnKind.Int64
      case "Float64" => ColumnKind.Float64
      case "Float32" => ColumnKind.Float32
      case "Bool" => ColumnKind.Bool
      case "Utf8" => ColumnKind.Utf8
      case "Date" => ColumnKind.Date
      case "Timestamp" => ColumnKind.Timestamp
      case "Time" => ColumnKind.Time
      case "Binary" => ColumnKind.Binary
      case "Uuid" => ColumnKind.Uuid
      case decimal(precision, scale) =>
        ColumnKind.Decimal(Integer.parseInt(precision), Integer.parseInt(scale))
      case other => fail(s"bad column kind $other")

  private def env(name: String): String =
    sys.env.get(name).map(_.trim).filter(_.nonEmpty) match
      case Some(value) => value
      case None => fail(s"set $name")

  private def envText(name: String, fallback: String): String =
    sys.env.get(name).map(_.trim).filter(_.nonEmpty).getOrElse(fallback)

  private def envInt(name: String, fallback: Int): Int =
    sys.env.get(name).map(_.trim).filter(_.nonEmpty) match
      case Some(value) => Integer.parseInt(value)
      case None => fallback

  private def envLong(name: String): Long =
    java.lang.Long.parseLong(env(name))

  private def messageOf(error: Throwable): String =
    Option(error.getMessage).getOrElse("")

  private def fail(text: String): Nothing =
    println("OUTCOME error")
    println(s"ERROR $text")
    sys.exit(1)
