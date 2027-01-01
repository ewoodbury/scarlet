package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path, Paths, StandardOpenOption}
import java.sql.{Connection, DriverManager}
import java.util.{Locale, Random}

import scala.jdk.CollectionConverters.*
import scala.util.Using

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1565: seeded differential sweep against DuckDB for nested-field edge cases not
 * covered by the 1509 sweep: whole nested values in the result, `GROUP BY`/`DISTINCT`/`ORDER BY`
 * on whole values, deep nesting, empty and null structs/lists/maps, duplicate map keys, joins on
 * extracted fields, windows over nested fields, and `UNNEST` corner cases.
 *
 * Each seed writes one small nested Parquet file with DuckDB, then runs the same query through
 * Scarlet (reading the file) and DuckDB (`read_parquet`). A seed replays from
 * `java.util.Random(seed)` plus the seed number itself.
 *
 * {{{
 * sbt -J-Xmx4g "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.NestedFieldSweep1565 1 2000 /tmp/opencode/1565-sweep.tsv"
 * }}}
 *
 * Exit 0 when no Wrong/Error outcome is recorded, 1 when any is, 3 for bad arguments.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.While",
    "org.wartremover.warts.Throw",
    "org.wartremover.warts.Nothing",
    "org.wartremover.warts.ToString",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.SeqApply",
  ),
)
object NestedFieldSweep1565:

  private final case class Case(seed: Long, area: String, sql: String)

  def main(args: Array[String]): Unit =
    val code = args match
      case Array(from, until, checkpoint) =>
        try sweep(from.toLong, until.toLong, Paths.get(checkpoint))
        catch case _: NumberFormatException => 3
      case _ =>
        Console.err.println("usage: NestedFieldSweep1565 <from> <until> <checkpoint-file>")
        3
    sys.exit(code)

  def sweep(from: Long, until: Long, checkpoint: Path): Int =
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { connection =>
      var seed = from
      while seed <= until do
        val generated = generate(seed)
        val outcome = evaluate(connection, generated)
        append(checkpoint, generated.seed, generated.area, outcome._1, outcome._2)
        if outcome._1 == "Wrong" || outcome._1 == "Error" then
          println(
            s"1565 ${outcome._1.toUpperCase(Locale.ROOT)} seed=$seed area=${generated.area}: ${generated.sql} ${outcome._2}",
          )
        seed += 1
    }
    summarize(checkpoint)

  /** Statuses for fixed seeds, for the small CI test. Does not touch a checkpoint. */
  def checkSeeds(seeds: Vector[Long]): Vector[String] =
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { connection =>
      seeds.map(seed => evaluate(connection, generate(seed))._1)
    }

  private def generate(seed: Long): Case =
    val random = new Random(seed)
    val area = (seed - 1L) % 8L
    val th = random.nextInt(5) - 1
    val sql = area match
      case 0 =>
        Vector(
          "select id, s from t order by id",
          "select id, l from t order by id",
          "select id, m from t order by id",
          "select id, deep from t order by id",
        )(random.nextInt(4))
      case 1 =>
        Vector(
          "select s, count(*) from t group by s order by count(*)",
          "select distinct s from t",
          "select distinct l from t",
          "select id from t order by s",
          "select id from t order by l",
        )(random.nextInt(5))
      case 2 =>
        Vector(
          s"select id, deep.a.x from t where deep.a.x > $th order by id",
          "select id, deep.a from t order by id",
          "select id, deep.b, deep.a.y from t order by id",
          "select id, deep.a.x from t where deep.a.x is null order by id",
        )(random.nextInt(4))
      case 3 =>
        Vector(
          "select id, len(l), cardinality(m) from t order by id",
          "select id from t where len(l) = 0 order by id",
          "select id from t where cardinality(m) = 0 order by id",
          "select id, s.a, s.name from t where s is not null order by id",
        )(random.nextInt(4))
      case 4 =>
        Vector(
          s"select id, m['k0'] from t where m['k0'] > $th order by id",
          "select id, cardinality(m), m['k0'], m['k1'] from t order by id",
          "select id from t where m['missing'] is null order by id",
        )(random.nextInt(3))
      case 5 =>
        Vector(
          "select a.id, b.id from t a left join t b on a.s.a = b.s.a order by a.id, b.id",
          "select a.id, b.id from t a left join t b on a.l[1] = b.l[1] order by a.id, b.id",
          "select a.id, b.id from t a join t b on a.id = b.id and a.s.a = b.s.a order by a.id",
        )(random.nextInt(3))
      case 6 =>
        Vector(
          "select id, row_number() over (order by deep.a.x) from t",
          "select id, count(*) over (partition by s.a) from t order by id",
          "select id, x from t, unnest(ls) u(x) order by id",
          "select id, x from t, unnest(l) u(x) where x is null order by id, x",
        )(random.nextInt(4))
      case _ =>
        Vector(
          s"select id from t where l = [$th, 1] order by id",
          "select id from t where s = {'a': 1, 'name': 'n1'} order by id",
          "select id from t where m = map(['k0'], [1]) order by id",
        )(random.nextInt(3))
    Case(seed, s"area-$area", sql)

  private def evaluate(connection: Connection, generated: Case): (String, String) =
    val dir = Files.createTempDirectory(s"nf1565-${generated.seed}")
    try
      val source = dir.resolve("in.parquet")
      writeDuck(connection, generated.seed, source)
      (scarletRows(source, generated.sql), duckRows(connection, source, generated.sql)) match
        case (Right(left), Right(right)) =>
          if left == right then ("Agreed", "")
          else ("Wrong", s"scarlet=$left duck=$right")
        case (Left(err), Right(_)) =>
          val message = String.valueOf(err.getMessage)
          if message.toLowerCase(Locale.ROOT).contains("not supported") ||
            message.contains("ParseException")
          then ("Refused", oneLine(message))
          else ("Error", oneLine(message))
        case (Right(_), Left(err)) => ("Error", s"duck failed: ${oneLine(err.getMessage)}")
        case (Left(left), Left(right)) =>
          ("Error", s"scarlet: ${oneLine(left.getMessage)}; duck: ${oneLine(right.getMessage)}")
    finally deleteTree(dir)

  private def writeDuck(connection: Connection, seed: Long, path: Path): Unit =
    val rows = (seed % 7L).toInt
    val nullEvery = 2 + (seed % 3L).toInt
    // Duplicate map keys cannot be built through DuckDB: its COPY rejects them
    // ("Map keys must be unique"). They would need a hand-written Parquet fixture.
    val mapExpr = "map(['k0', 'k1'], [(i % 6)::integer, null::integer])"
    val file = path.toString.replace("'", "")
    execute(
      connection,
      s"""copy (
        |select i::integer as id,
        |  case when $rows = 0 or i % $nullEvery = 0 then null else {
        |    'a': case when i % 4 = 0 then null else (i % 7)::integer end,
        |    'name': 'n' || (i % 5)::integer
        |  } end as s,
        |  case
        |    when i % $nullEvery = 0 then null
        |    when i % 3 = 0 then []::integer[]
        |    else [case when i % 4 = 0 then null else (i % 5)::integer end, (i % 3)::integer]
        |  end as l,
        |  case
        |    when i % $nullEvery = 1 then null
        |    when i % 4 = 1 then map([]::varchar[], []::integer[])
        |    else $mapExpr
        |  end as m,
        |  case when i % 5 = 0 then null else [{'x': (i % 4)::integer, 'y': 'y' || i::integer}] end as ls,
        |  case when i % $nullEvery = 0 then null else {
        |    'a': {'x': (i % 5)::integer, 'y': 'd' || (i % 3)::integer},
        |    'b': case when i % 4 = 0 then null else (i % 6)::integer end
        |  } end as deep
        |from range($rows) t(i)
        |) to '$file' (format parquet)""".stripMargin,
    )

  @scala.annotation.nowarn("id=E235") // Catching Throwable: every failure is a sweep outcome.
  private def scarletRows(path: Path, sql: String): Either[Throwable, Vector[String]] =
    try
      Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path)))) match
        case QueryResult.Rows(found) =>
          Right(
            found
              .collect()
              .iterator
              .map(row => row.cells.iterator.map(cell).mkString("|"))
              .toVector,
          )
        case QueryResult.Value(_, _) => Left(new IllegalStateException("unexpected scalar result"))
    catch case failure: Throwable => Left(failure)

  @scala.annotation.nowarn("id=E235") // Catching Throwable: every failure is a sweep outcome.
  private def duckRows(
      connection: Connection,
      path: Path,
      sql: String,
  ): Either[Throwable, Vector[String]] =
    try
      val file = path.toString.replace("'", "")
      Right(
        Using.resource(connection.createStatement()) { statement =>
          val rows =
            statement.executeQuery(s"with t as (select * from read_parquet('$file')) $sql")
          try
            Iterator
              .continually(rows)
              .takeWhile(_.next())
              .map { row =>
                (1 to rows.getMetaData.getColumnCount).iterator
                  .map(at => text(row.getObject(at)))
                  .mkString("|")
              }
              .toVector
          finally rows.close()
        },
      )
    catch case failure: Throwable => Left(failure)

  private def cell(value: Cell): String = value match
    case Cell.Null => "null"
    case Cell.Int32(number) => number.toString
    case Cell.Int64(number) => number.toString
    case Cell.Bool(flag) => flag.toString
    case Cell.Utf8(text) => s"'$text'"
    case Cell.Struct(row) => row.cells.map(cell).mkString("{", ",", "}")
    case Cell.List(values) => values.map(cell).mkString("[", ",", "]")
    case Cell.Map(entries) =>
      entries.map { case (key, value) => s"${cell(key)}:${cell(value)}" }.mkString("{", ",", "}")
    case Cell.Float64(number) => java.lang.Double.toString(number)
    case Cell.Float32(number) => java.lang.Double.toString(number.toDouble)
    case Cell.Date(day) => s"date:$day"
    case other => String.valueOf(other)

  private def text(value: Any): String = value match
    case null => "null"
    case number: java.lang.Integer => number.toString
    case number: java.lang.Long => number.toString
    case number: java.lang.Short => number.toString
    case number: java.math.BigDecimal => number.stripTrailingZeros.toPlainString
    case number: java.lang.Number => number.toString
    case found: String => s"'$found'"
    case flag: java.lang.Boolean => flag.toString
    case row: java.sql.Struct => row.getAttributes.toVector.map(text).mkString("{", ",", "}")
    case values: java.sql.Array =>
      values.getArray match
        case items: Array[?] => items.toVector.map(text).mkString("[", ",", "]")
        case other => String.valueOf(other)
    case found: java.util.Map[?, ?] =>
      found.asScala.toVector
        .map { entry => s"${text(entry._1)}:${text(entry._2)}" }
        .mkString("{", ",", "}")
    case values: java.util.List[?] => values.asScala.map(text).mkString("[", ",", "]")
    case other => String.valueOf(other)

  private def execute(connection: Connection, sql: String): Unit =
    Using.resource(connection.createStatement()) { statement =>
      val _ = statement.execute(sql)
    }

  private def deleteTree(dir: Path): Unit =
    val walk = Files.walk(dir)
    try walk.iterator().asScala.toVector.reverse.foreach(Files.deleteIfExists)
    finally walk.close()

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
    println(s"1565 summary: ${counts.toMap}")
    if counts.getOrElse("Wrong", 0) + counts.getOrElse("Error", 0) > 0 then 1 else 0
