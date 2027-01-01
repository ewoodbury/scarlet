package com.ewoodbury.scarlet.execution

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardOpenOption}
import java.sql.{Connection, DriverManager, Types}
import java.time.LocalDate
import java.util.Random

import scala.jdk.CollectionConverters.*
import scala.util.Using
import scala.util.control.NonFatal

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.ClosedKernelRefusal
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1495: seeded differential sweep against DuckDB for three areas not covered by
 * assignments 1497 and 1498, on scarlet `main` after #2106:
 *
 *   - seeds 1–20000: `EXISTS` on several columns (one to three equi-key equalities plus an
 *     optional guard, in `WHERE`, `OR`, `NOT`, `CASE` or the select list);
 *   - seeds 20001–40000: grouping sets over a join (`GROUPING SETS`, `ROLLUP`, `CUBE`), with null
 *     grouping keys;
 *   - seeds 40001–60000: dates — literals, casts, comparisons, date arithmetic, grouping and
 *     filtering by date.
 *
 * Tables are 0–4 rows with nulls and duplicates. Rows are compared as unordered multisets of
 * canonical text, so result order and omitted-set NULLs do not hide a mismatch. Each seed replays
 * directly from `java.util.Random(seed)`; one tab-separated line per seed goes to the checkpoint
 * file, and a later run with the same checkpoint skips recorded seeds.
 *
 * {{{
 * sbt -J-Xmx4g "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.RandomSweep1495 1 20000 /tmp/opencode/1495-sweep.tsv"
 * }}}
 *
 * Exit 0 when no failure is recorded, 2 when any wrong answer is recorded, else 1 when any other
 * result fails, 3 for bad arguments.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.While",
    "org.wartremover.warts.Throw",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.Nothing",
    "org.wartremover.warts.ToString",
  ),
)
object RandomSweep1495:

  private final case class Case(
      seed: Long,
      area: String,
      sql: String,
      scarlet: Map[String, Dataset[Row]],
      duckDdl: Vector[String],
  )

  def main(args: Array[String]): Unit =
    val code = args match
      case Array(from, until, checkpoint) =>
        try sweep(from.toLong, until.toLong, Paths.get(checkpoint))
        catch case _: NumberFormatException => 3
      case _ =>
        Console.err.println("usage: RandomSweep1495 <from> <until> <checkpoint-file>")
        3
    sys.exit(code)

  def sweep(from: Long, until: Long, checkpoint: Path): Int =
    ExecutionModuleSupport.initialize()
    val done = readDone(checkpoint)
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { connection =>
      var seed = from
      while seed <= until do
        if !done.contains(seed) then
          val result = runSeed(connection, seed)
          append(checkpoint, result)
          if seed % 1000L == 0L then println(s"SWEEP progress seed=$seed")
        seed += 1
    }
    printSummary(checkpoint)
    summaryCode(checkpoint)

  /** Statuses for fixed seeds, for the small CI test. Does not touch a checkpoint. */
  def checkSeeds(seeds: Vector[Long]): Vector[String] =
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { connection =>
      seeds.map(seed => runSeed(connection, seed).status)
    }

  private final case class Outcome(
      seed: Long,
      area: String,
      status: String,
      rows: Int,
      millis: Long,
      detail: String,
  )

  private def runSeed(connection: Connection, seed: Long): Outcome =
    val generated = generate(seed)
    val started = System.nanoTime()
    val outcome = evaluate(connection, generated)
    outcome.copy(millis = (System.nanoTime() - started) / 1000000L)

  private def evaluate(connection: Connection, generated: Case): Outcome =
    scarletAnswer(generated.sql, generated.scarlet) match
      case Left(status, detail) =>
        duckAnswer(connection, generated) match
          case Right(_) =>
            Outcome(generated.seed, generated.area, status, -1, 0L, s"${generated.sql} $detail")
          case Left(duckDetail) =>
            Outcome(
              generated.seed,
              generated.area,
              "DuckDbError",
              -1,
              0L,
              s"${generated.sql} $detail; $duckDetail",
            )
      case Right(scarlet) =>
        duckAnswer(connection, generated) match
          case Left(detail) =>
            Outcome(
              generated.seed,
              generated.area,
              "DuckDbError",
              scarlet.length,
              0L,
              s"${generated.sql} $detail",
            )
          case Right(duck) =>
            if scarlet == duck then
              Outcome(generated.seed, generated.area, "Agreed", scarlet.length, 0L, "")
            else
              Outcome(
                generated.seed,
                generated.area,
                "Wrong",
                scarlet.length,
                0L,
                s"${generated.sql} scarlet=$scarlet duck=$duck",
              )

  private def scarletAnswer(
      sql: String,
      tables: Map[String, Dataset[Row]],
  ): Either[(String, String), Vector[String]] =
    try
      Sql.run(sql, tables) match
        case QueryResult.Rows(found) =>
          Right(found.collect().toVector.map(row => row.cells.map(canonical).mkString("|")).sorted)
        case QueryResult.Value(_, _) => Left(("Error", "unexpected scalar result"))
    catch
      case failure if isRefusal(failure) => Left(("Refused", oneLine(shown(failure))))
      case failure: Throwable => Left(("Error", oneLine(shown(failure))))

  private def duckAnswer(connection: Connection, generated: Case): Either[String, Vector[String]] =
    try
      Using.resource(connection.createStatement()) { statement =>
        generated.duckDdl.foreach(statement.execute)
        val results = statement.executeQuery(generated.sql)
        var rows = Vector.empty[String]
        while results.next() do
          val cells = Vector.tabulate(results.getMetaData.getColumnCount)(ordinal =>
            cell(results, ordinal + 1),
          )
          rows = rows :+ cells.mkString("|")
        Right(rows.sorted)
      }
    catch case NonFatal(failure) => Left("duck " + oneLine(shown(failure)))

  private def cell(results: java.sql.ResultSet, ordinal: Int): String =
    if results.getObject(ordinal) == null || results.wasNull then "NULL"
    else
      results.getMetaData.getColumnType(ordinal) match
        case Types.DATE | 93 =>
          s"date:${results.getDate(ordinal).toLocalDate.toEpochDay}" // DuckDB JDBC reports DATE as 93
        case Types.INTEGER | Types.SMALLINT | Types.TINYINT =>
          canonicalInt(results.getInt(ordinal))
        case Types.BIGINT => canonicalInt(results.getLong(ordinal))
        case Types.BOOLEAN | Types.BIT => String.valueOf(results.getBoolean(ordinal))
        case Types.VARCHAR | Types.CHAR => results.getString(ordinal)
        case Types.OTHER => results.getString(ordinal) // DuckDB JDBC reports text columns as OTHER
        case other => throw new IllegalArgumentException(s"unsupported duckdb type $other")

  private def canonicalInt(value: Long): String =
    java.math.BigDecimal.valueOf(value).stripTrailingZeros.toPlainString

  private def canonical(value: Cell): String = value match
    case Cell.Null => "NULL"
    case Cell.Bool(flag) => String.valueOf(flag)
    case Cell.Int32(number) => canonicalInt(number.toLong)
    case Cell.Int64(number) => canonicalInt(number)
    case Cell.Float64(number) => java.lang.Double.toString(number)
    case Cell.Float32(number) => java.lang.Double.toString(number.toDouble)
    case Cell.Utf8(text) => text
    case Cell.Date(day) => s"date:$day"
    case Cell.Decimal(_, scale, unscaled) =>
      java.math.BigDecimal.valueOf(unscaled, scale).stripTrailingZeros.toPlainString
    case other => String.valueOf(other)

  private def isRefusal(failure: Throwable): Boolean =
    failure match
      case _: ScarletUserException | _: ScarletUnsupportedException | _: ScarletResourceException |
          _: ClosedKernelRefusal | _: MemoryLimitExceededException =>
        true
      case _ => false

  private def shown(failure: Throwable): String =
    failure.getClass.getName + " " + Option(failure.getMessage).getOrElse("")

  private def oneLine(text: String): String =
    val flat = text.replace('\n', ' ').replace('\t', ' ')
    if flat.length <= 240 then flat else flat.take(240)

  /**
   * Area by seed range: 1–20000 multi-column EXISTS, 20001–40000 grouping sets, 40001–60000 dates.
   */
  private def generate(seed: Long): Case =
    if seed <= 20000L then multiExists(seed)
    else if seed <= 40000L then groupingSets(seed)
    else dates(seed)

  // --- Area 1: EXISTS on several columns -------------------------------------------------------

  private def multiExists(seed: Long): Case =
    val rng = new Random(seed)
    def value(): Option[Int] = if rng.nextInt(4) == 0 then None else Some(rng.nextInt(4))
    def table(): Vector[(Option[Int], Option[Int], Option[Int])] =
      Vector.tabulate(rng.nextInt(5))(_ => (value(), value(), value()))
    val outer = table()
    val inner = table()
    val keyCount = 1 + rng.nextInt(3)
    val keys = Vector("a", "b", "c").take(keyCount)
    val equalities = keys.map(key => s"u.$key = o.$key").mkString(" and ")
    val guard =
      if rng.nextBoolean() then
        val column = keys(rng.nextInt(keys.length))
        s" and u.$column > ${rng.nextInt(4)}"
      else ""
    val exists = s"exists (select 1 from u where $equalities$guard)"
    val sql = rng.nextInt(5) match
      case 0 => s"select o.a as a, o.b as b, o.c as c from o where $exists"
      case 1 => s"select o.a as a, o.b as b from o where $exists or o.a > 1"
      case 2 => s"select o.a as a from o where not ($exists)"
      case 3 => s"select o.a as a, case when $exists then 1 else 0 end as r from o"
      case _ => s"select o.a as a, $exists as r from o"
    val dataset = (rows: Vector[(Option[Int], Option[Int], Option[Int])]) =>
      DatasetPlans.ofColumns(
        Vector(
          nullableInts("a", rows),
          nullableInts("b", rows),
          nullableInts("c", rows),
        ),
        1,
      )
    Case(
      seed,
      s"exists-multi-$keyCount",
      sql,
      Map("o" -> dataset(outer), "u" -> dataset(inner)),
      Vector(
        "drop table if exists o",
        "drop table if exists u",
        "create table o (a integer, b integer, c integer)",
        "create table u (a integer, b integer, c integer)",
        insertInts("o", outer),
        insertInts("u", inner),
      ),
    )

  private def nullableInts(
      name: String,
      rows: Vector[(Option[Int], Option[Int], Option[Int])],
  ): WideInput =
    val column = name match
      case "a" => rows.map(_._1)
      case "b" => rows.map(_._2)
      case _ => rows.map(_._3)
    WideInput.nullableInts(
      name,
      column.map(_.getOrElse(0)).toArray,
      column.map(_.isDefined).toArray,
    )

  private def insertInts(
      name: String,
      rows: Vector[(Option[Int], Option[Int], Option[Int])],
  ): String =
    if rows.isEmpty then "select 1 where false"
    else
      val values =
        rows.map { case (a, b, c) => s"(${lit(a)}, ${lit(b)}, ${lit(c)})" }.mkString(", ")
      s"insert into $name values $values"

  private def lit(value: Option[Int]): String = value.map(_.toString).getOrElse("null")

  // --- Area 2: grouping sets over a join -------------------------------------------------------

  private def groupingSets(seed: Long): Case =
    val rng = new Random(seed)
    def nullableInt(): Option[Int] = if rng.nextInt(4) == 0 then None else Some(1 + rng.nextInt(3))
    def nullableText(): Option[String] =
      if rng.nextInt(4) == 0 then None else Some(Vector("a", "b", "c")(rng.nextInt(3)))
    val a = Vector.tabulate(rng.nextInt(5))(_ => (nullableInt(), nullableText(), nullableInt()))
    val b = Vector.tabulate(rng.nextInt(5))(_ => (nullableInt(), nullableText(), nullableInt()))
    val grouping = rng.nextInt(3) match
      case 0 => "grouping sets ((a.r), (b.s), (a.r, b.s), ())"
      case 1 => "rollup (a.r, b.s)"
      case _ => "cube (a.r, b.s)"
    val sql =
      s"select a.r as r, b.s as s, count(*) as c, sum(a.v) as total from a join b on a.k = b.k group by $grouping"
    val dataset = (rows: Vector[(Option[Int], Option[String], Option[Int])], textName: String) =>
      DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts(
            "k",
            rows.map(_._1.getOrElse(0)).toArray,
            rows.map(_._1.isDefined).toArray,
          ),
          WideInput.nullableStrings(
            textName,
            rows.map(_._2.getOrElse("")).toArray,
            rows.map(_._2.isDefined).toArray,
          ),
          WideInput.nullableInts(
            "v",
            rows.map(_._3.getOrElse(0)).toArray,
            rows.map(_._3.isDefined).toArray,
          ),
        ),
        1,
      )
    Case(
      seed,
      s"grouping-sets-$grouping",
      sql,
      Map("a" -> dataset(a, "r"), "b" -> dataset(b, "s")),
      Vector(
        "drop table if exists a",
        "drop table if exists b",
        "create table a (k integer, r varchar, v integer)",
        "create table b (k integer, s varchar, v integer)",
        insertMixed("a", a),
        insertMixed("b", b),
      ),
    )

  private def insertMixed(
      name: String,
      rows: Vector[(Option[Int], Option[String], Option[Int])],
  ): String =
    if rows.isEmpty then "select 1 where false"
    else
      val values =
        rows.map { case (k, t, v) => s"(${lit(k)}, ${litText(t)}, ${lit(v)})" }.mkString(", ")
      s"insert into $name values $values"

  private def litText(value: Option[String]): String =
    value.map(text => s"'$text'").getOrElse("null")

  // --- Area 3: dates ---------------------------------------------------------------------------

  private val datePool = Vector(
    LocalDate.of(2023, 12, 31),
    LocalDate.of(2024, 1, 1),
    LocalDate.of(2024, 1, 15),
    LocalDate.of(2024, 2, 29),
    LocalDate.of(2024, 3, 1),
  )

  private def dates(seed: Long): Case =
    val rng = new Random(seed)
    def day(): Option[Int] = if rng.nextInt(5) == 0 then None
    else Some(datePool(rng.nextInt(datePool.length)).toEpochDay.toInt)
    val rows = Vector.tabulate(rng.nextInt(6))(_ => (day(), 1 + rng.nextInt(3)))
    val literal = datePool(rng.nextInt(datePool.length))
    val sql = rng.nextInt(6) match
      case 0 => s"select d, count(*) as c from t group by d"
      case 1 => s"select d, n from t where d >= date '$literal'"
      case 2 => s"select d, count(*) as c from t where d >= cast('$literal' as date) group by d"
      case 3 => s"select d + interval ${1 + rng.nextInt(10)} day as d2, n from t"
      case 4 => s"select d, d - date '$literal' as days, n from t"
      case _ =>
        s"select date '$literal' + interval ${1 + rng.nextInt(10)} day as d, count(*) as c from t group by d"
    Case(
      seed,
      s"dates-${rng.nextInt(6)}",
      sql,
      Map(
        "t" -> DatasetPlans.ofColumns(
          Vector(
            WideInput.nullableDates(
              "d",
              rows.map(_._1.getOrElse(0)).toArray,
              rows.map(_._1.isDefined).toArray,
            ),
            WideInput.ints("n", rows.map(_._2).toArray),
          ),
          1,
        ),
      ),
      Vector(
        "drop table if exists t",
        "create table t (d date, n integer)",
        insertDates(rows),
      ),
    )

  private def insertDates(rows: Vector[(Option[Int], Int)]): String =
    if rows.isEmpty then "select 1 where false"
    else
      val values = rows.map { case (d, n) => s"(${litDate(d)}, $n)" }.mkString(", ")
      s"insert into t values $values"

  private def litDate(value: Option[Int]): String =
    value.map(day => s"date '${LocalDate.ofEpochDay(day.toLong)}'").getOrElse("null")

  private def readDone(checkpoint: Path): Set[Long] =
    if !Files.exists(checkpoint) then Set.empty
    else
      Files
        .readAllLines(checkpoint, StandardCharsets.UTF_8)
        .asScala
        .toVector
        .flatMap(line =>
          line.split("\t", -1).headOption.flatMap(text => scala.util.Try(text.toLong).toOption),
        )
        .toSet

  private def append(checkpoint: Path, outcome: Outcome): Unit =
    val line =
      s"${outcome.seed}\t${outcome.area}\t${outcome.status}\t${outcome.rows}\t${outcome.millis}\t" +
        s"${outcome.detail.replace('\t', ' ').replace('\n', ' ').replace('\r', ' ')}\n"
    Files.writeString(checkpoint, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND)

  private def printSummary(checkpoint: Path): Unit =
    val lines =
      if Files.exists(checkpoint) then
        Files.readAllLines(checkpoint, StandardCharsets.UTF_8).asScala.toVector
      else Vector.empty[String]
    println(s"SWEEP completed=${lines.length} checkpoint=$checkpoint")
    lines
      .groupBy(line => line.split("\t", -1).take(3).mkString("/"))
      .toVector
      .sortBy(_._1)
      .foreach { case (key, group) => println(s"SWEEP $key ${group.length}") }

  private def summaryCode(checkpoint: Path): Int =
    if !Files.exists(checkpoint) then 0
    else
      val statuses = Files
        .readAllLines(checkpoint, StandardCharsets.UTF_8)
        .asScala
        .toVector
        .flatMap(line => line.split("\t", -1).lift(2).map(_.trim))
      if statuses.contains("Wrong") then 2
      else if statuses.exists(s => s != "Agreed") then 1
      else 0
