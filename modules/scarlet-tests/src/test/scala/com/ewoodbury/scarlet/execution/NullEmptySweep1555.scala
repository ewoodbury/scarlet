package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path, Paths, StandardOpenOption}
import java.sql.{Connection, DriverManager, Types}
import java.util.Random

import scala.util.Using
import scala.util.control.NonFatal

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.ClosedKernelRefusal
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1555: seeded differential sweep against DuckDB for null and empty semantics:
 * three-valued logic, `NOT IN`/`IN` with nulls, aggregates over empty or all-null groups, outer
 * joins with null keys, `DISTINCT` and `GROUP BY` on nulls, and window frames.
 *
 * Tables hold 0-4 rows with a high null density. Rows are compared as unordered multisets of
 * canonical text. Each seed replays directly from `java.util.Random(seed)`.
 *
 * {{{
 * sbt -J-Xmx4g "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.NullEmptySweep1555 1 2000 /tmp/opencode/1555-sweep.tsv"
 * }}}
 *
 * Exit 0 when no Wrong/Error outcome is recorded, 1 when any is, 3 for bad arguments.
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
object NullEmptySweep1555:

  private final case class Case(
      seed: Long,
      area: String,
      sql: String,
      tables: Map[String, Dataset[Row]],
  )

  def main(args: Array[String]): Unit =
    val code = args match
      case Array(from, until, checkpoint) =>
        try sweep(from.toLong, until.toLong, Paths.get(checkpoint))
        catch case _: NumberFormatException => 3
      case _ =>
        Console.err.println("usage: NullEmptySweep1555 <from> <until> <checkpoint-file>")
        3
    sys.exit(code)

  def sweep(from: Long, until: Long, checkpoint: Path): Int =
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { connection =>
      var seed = from
      while seed <= until do
        val generated = generate(seed)
        evaluate(connection, generated) match
          case Outcome(_, status, detail) =>
            append(checkpoint, generated.seed, generated.area, status, detail)
            if status == "Wrong" || status == "Error" then
              println(
                s"1555 ${status.toUpperCase(java.util.Locale.ROOT)} seed=$seed area=${generated.area}: ${generated.sql} $detail",
              )
        seed += 1
    }
    summarize(checkpoint)

  /** Statuses for fixed seeds, for the small CI test. Does not touch a checkpoint. */
  def checkSeeds(seeds: Vector[Long]): Vector[String] =
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { connection =>
      seeds.map(seed => evaluate(connection, generate(seed)).status)
    }

  private final case class Outcome(area: String, status: String, detail: String)

  private def generate(seed: Long): Case =
    val random = new Random(seed)
    def pickInt(): Option[Int] =
      random.nextInt(5) match
        case 0 => None
        case 1 => Some(0)
        case 2 => Some(1)
        case 3 => Some(2)
        case _ => Some(-1)
    def pickText(): Option[String] =
      random.nextInt(4) match
        case 0 => None
        case 1 => Some("a")
        case 2 => Some("b")
        case _ => Some("")
    val tRows = random.nextInt(5)
    val tIds = Vector.tabulate(tRows)(index => index + 1)
    val tKs = Vector.fill(tRows)(pickInt())
    val tSs = Vector.fill(tRows)(pickText())
    val t = Dataset.fromColumns(
      Vector(
        Column.nullableInt32("id", tIds.toArray, tIds.map(_ => true).toArray),
        Column.nullableInt32("k", tKs.map(_.getOrElse(0)).toArray, tKs.map(_.isDefined).toArray),
        Column.nullableUtf8("s", tSs.map(_.getOrElse("")).toArray, tSs.map(_.isDefined).toArray),
      ),
    )
    val uRows = random.nextInt(4)
    val uKs = Vector.fill(uRows)(pickInt())
    val uVs = Vector.fill(uRows)(pickText())
    val u = Dataset.fromColumns(
      Vector(
        Column.nullableInt32("k", uKs.map(_.getOrElse(0)).toArray, uKs.map(_.isDefined).toArray),
        Column.nullableUtf8("v", uVs.map(_.getOrElse("")).toArray, uVs.map(_.isDefined).toArray),
      ),
    )
    val tables = Map("t" -> t, "u" -> u)
    val lit = random.nextInt(3) - 1
    val text = Vector("a", "b", "")(random.nextInt(3))
    val area = (seed - 1L) % 6L
    val sql = area match
      case 0 =>
        Vector(
          s"select id, k, s from t where k = $lit",
          s"select id, k, s from t where not (k = $lit)",
          s"select id, k, s from t where k <> $lit",
          "select id, k, s from t where k is null",
          "select id, k, s from t where k is not null",
          s"select id, k, s, case when k = $lit then 'hit' when k is null then 'null' else 'miss' end from t",
          s"select id, k, s from t where k = $lit or s = '$text'",
          "select id, coalesce(k, 99) from t",
        )(random.nextInt(8))
      case 1 =>
        Vector(
          "select id, k from t where k not in (select k from u)",
          "select id, k from t where k in (select k from u)",
          "select id, k from t where not (k in (select k from u))",
          "select id, k from t where k not in (1, 2, null)",
          "select id, k from t where k in (1, 2, null)",
        )(random.nextInt(5))
      case 2 =>
        Vector(
          "select count(*), count(k), sum(k), avg(k), min(k), max(k) from t",
          "select count(*), count(k), sum(k), avg(k), min(k), max(k) from t where false",
          "select count(*), count(k), sum(k) from t where k is null",
          "select k, count(*), count(k), sum(k) from t group by k",
          "select k, count(*) from t where k is null group by k",
        )(random.nextInt(5))
      case 3 =>
        Vector(
          "select t.id, t.k, u.k, u.v from t left join u on t.k = u.k",
          "select t.id, t.k, u.k, u.v from t left join u on t.k = u.k where u.k is null",
          "select t.id, t.k, u.k, u.v from t full join u on t.k = u.k",
          "select t.id, t.k, u.k, u.v from t right join u on t.k = u.k",
        )(random.nextInt(4))
      case 4 =>
        Vector(
          "select distinct k from t",
          "select distinct s from t",
          "select k, count(*) from t group by k",
          "select s, count(*) from t group by s",
          "select distinct k, s from t",
        )(random.nextInt(5))
      case _ =>
        Vector(
          "select id, k, row_number() over (partition by k order by id) from t",
          "select id, k, rank() over (partition by k order by id) from t",
          "select id, k, sum(k) over (partition by k order by id) from t",
          "select id, k, count(*) over (partition by k) from t",
        )(random.nextInt(4))
    Case(seed, s"area-$area", sql, tables)

  private def evaluate(connection: Connection, generated: Case): Outcome =
    scarletAnswer(generated.sql, generated.tables) match
      case Left(status, detail) =>
        duckAnswer(connection, generated) match
          case Right(_) => Outcome(generated.area, status, s"${generated.sql} $detail")
          case Left(duckDetail) =>
            Outcome(generated.area, "Refused", s"both refuse; duck: $duckDetail")
      case Right(scarletRows) =>
        duckAnswer(connection, generated) match
          case Right(duckRows) =>
            if scarletRows == duckRows then Outcome(generated.area, "Agreed", "")
            else
              Outcome(
                generated.area,
                "Wrong",
                s"${generated.sql} scarlet=$scarletRows duck=$duckRows",
              )
          case Left(duckDetail) => Outcome(generated.area, "Error", s"duck failed: $duckDetail")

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
      case failure if isRefusal(failure) => Left(("Refused", oneLine(failure.getMessage)))
      case failure: Throwable =>
        Left(("Error", oneLine(failure.getClass.getName + " " + failure.getMessage)))

  private def duckAnswer(connection: Connection, generated: Case): Either[String, Vector[String]] =
    try
      Using.resource(connection.createStatement()) { statement =>
        statement.execute("drop table if exists t")
        statement.execute("drop table if exists u")
        statement.execute("create table t(id integer, k integer, s varchar)")
        statement.execute("create table u(k integer, v varchar)")
        load(statement, "t", generated.tables("t"))
        load(statement, "u", generated.tables("u"))
        val results = statement.executeQuery(generated.sql)
        try
          var rows = Vector.empty[String]
          while results.next() do
            val cells = Vector.tabulate(results.getMetaData.getColumnCount)(ordinal =>
              cell(results, ordinal + 1),
            )
            rows = rows :+ cells.mkString("|")
          Right(rows.sorted)
        finally results.close()
      }
    catch case NonFatal(failure) => Left(oneLine(failure.getMessage))

  private def load(statement: java.sql.Statement, name: String, dataset: Dataset[Row]): Unit =
    val appender = statement.getConnection
      .unwrap(classOf[org.duckdb.DuckDBConnection])
      .createAppender(org.duckdb.DuckDBConnection.DEFAULT_SCHEMA, name)
    try
      dataset.collect().foreach { row =>
        val _ = appender.beginRow()
        row.cells.foreach {
          case Cell.Null => appender.appendNull()
          case Cell.Int32(value) => appender.append(value)
          case Cell.Utf8(text) => appender.append(text)
          case other => throw new IllegalArgumentException(s"unexpected cell $other")
        }
        val _ = appender.endRow()
      }
    finally appender.close()

  private def cell(results: java.sql.ResultSet, ordinal: Int): String =
    if results.getObject(ordinal) == null || results.wasNull then "NULL"
    else
      results.getMetaData.getColumnType(ordinal) match
        case Types.INTEGER | Types.SMALLINT | Types.TINYINT =>
          canonicalInt(results.getInt(ordinal))
        case Types.BIGINT => canonicalInt(results.getLong(ordinal))
        case Types.BOOLEAN | Types.BIT => String.valueOf(results.getBoolean(ordinal))
        case _ => results.getString(ordinal)

  private def canonicalInt(value: Long): String =
    java.math.BigDecimal.valueOf(value).stripTrailingZeros.toPlainString

  private def canonical(value: Cell): String = value match
    case Cell.Null => "NULL"
    case Cell.Bool(flag) => String.valueOf(flag)
    case Cell.Int32(number) => canonicalInt(number.toLong)
    case Cell.Int64(number) => canonicalInt(number)
    case Cell.Utf8(text) => text
    case Cell.Float64(number) => java.lang.Double.toString(number)
    case Cell.Float32(number) => java.lang.Double.toString(number.toDouble)
    case Cell.Date(day) => s"date:$day"
    case Cell.Decimal(_, scale, unscaled) =>
      java.math.BigDecimal.valueOf(unscaled, scale).stripTrailingZeros.toPlainString
    case other => String.valueOf(other)

  private def isRefusal(failure: Throwable): Boolean = failure match
    case _: ScarletUserException | _: ScarletUnsupportedException | _: ScarletResourceException |
        _: ClosedKernelRefusal | _: MemoryLimitExceededException =>
      true
    case _ => false

  private def oneLine(text: String): String =
    val flat = Option(text).getOrElse("").replace('\n', ' ').replace('\t', ' ')
    if flat.length <= 240 then flat else flat.take(240)

  private def append(
      checkpoint: Path,
      seed: Long,
      area: String,
      status: String,
      detail: String,
  ): Unit =
    Files.createDirectories(checkpoint.getParent)
    Files.writeString(
      checkpoint,
      s"$seed\t$area\t$status\t$detail\n",
      StandardOpenOption.CREATE,
      StandardOpenOption.APPEND,
      StandardOpenOption.WRITE,
    )

  private def summarize(checkpoint: Path): Int =
    val lines = Files.readString(checkpoint).split("\n").filter(_.nonEmpty)
    val counts = lines.map(_.split("\t")).groupMapReduce(_(2))(_ => 1)((a, b) => a + b)
    println(s"1555 summary: ${counts.toMap}")
    if counts.getOrElse("Wrong", 0) + counts.getOrElse("Error", 0) > 0 then 1 else 0
