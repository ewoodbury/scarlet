package com.ewoodbury.scarlet.execution

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager}
import java.util.Locale
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.jdk.CollectionConverters.*

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, QueryOptions, Row}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{PreparedQuery, QueryResult, Sql, SqlParam}

/**
 * The time of a small query, for Scarlet and for DuckDB through JDBC.
 *
 * With no arguments the program starts `LATENCY_PROCESSES` new processes (default 5) for each
 * engine and case and prints the median of each number over them. Engines and cases take turns, so
 * that a slow minute of the machine reaches all of them. `LATENCY_ENGINES` and `LATENCY_CASES`
 * choose some of them, `LATENCY_JVM` holds more flags for the new processes, and `LATENCY_WARM` is
 * the number of warm-up runs (default 2000; 0 stops each process after 21 runs).
 *
 *   - `parquet` groups the 25 rows of a file and opens the file in every run.
 *   - `memory` runs the same query over a table in memory.
 *   - `prepared` runs a prepared statement over the file with another parameter in every run.
 *
 * `first_ms` runs from the entry of `main` to the last row of the first query, so it includes
 * opening the engine and making the table. `jvm_ms` adds the start of the JVM. `classes` is what
 * the JVM has loaded after the first query, with about 30 classes of the counter itself.
 *
 * With the arguments `names FILE` it writes the classes of a first query to `FILE` instead, in the
 * order the cases load them. That is the list the SQL module loads ahead.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.DefaultArguments",
  ),
)
object Latency:

  private val Engines = Vector("scarlet", "duckdb")
  private val Cases = Vector("parquet", "memory", "prepared")
  private val Callers = 16
  private val EarlyRuns = 20
  private val Rows = 25

  private val Numbers = Vector(
    "first_ms",
    "jvm_ms",
    "classes",
    "runs2_21_ms",
    "warm_p50_ms",
    "warm_p99_ms",
    "callers16_p50_ms",
    "callers16_p99_ms",
  )

  /** One engine with one case. `run` returns the number of rows. */
  private trait Query:
    def run(turn: Int): Int

    /** The same query for one more thread. */
    def another(): Query

  def main(args: Array[String]): Unit =
    // Nothing may run before the child's clock starts, or the first query looks faster.
    if args.length == 4 && args(0) == "child" then
      val start = System.nanoTime()
      child(start, args(1), args(2), args(3))
      // The pool of the engine keeps threads.
      System.exit(0)
    else if args.length == 2 && args(0) == "names" then names(Paths.get(args(1)))
    else parent()

  private def child(start: Long, engine: String, what: String, file: String): Unit =
    val query = if engine == "scarlet" then scarlet(what, file) else duckdb(what, file)
    checked(query, 0)
    val first = millis(System.nanoTime() - start)
    val sinceJvm = System.currentTimeMillis() - ManagementFactory.getRuntimeMXBean.getStartTime
    val classes = ManagementFactory.getClassLoadingMXBean.getTotalLoadedClassCount
    val early = timed(query, 1, EarlyRuns)
    val warmUp = sys.env.get("LATENCY_WARM").flatMap(_.toIntOption).getOrElse(2000)
    val base = Vector(first, sinceJvm.toDouble, classes.toDouble, quantile(early, 0.5))
    val warm =
      if warmUp <= 0 then Vector.empty[Double]
      else
        val _ = timed(query, EarlyRuns + 1, warmUp)
        val alone = timed(query, 0, 1000)
        val together = atOnce(query)
        Vector(
          quantile(alone, 0.5),
          quantile(alone, 0.99),
          quantile(together, 0.5),
          quantile(together, 0.99),
        )
    println((base ++ warm).mkString("LATENCY ", " ", ""))

  private def checked(query: Query, turn: Int): Unit =
    val rows = query.run(turn)
    if rows != 5 then throw new IllegalStateException(s"expected 5 rows, got $rows")

  private def timed(query: Query, from: Int, runs: Int): Array[Double] =
    val times = new Array[Double](runs)
    var run = 0
    while run < runs do
      val start = System.nanoTime()
      checked(query, from + run)
      times(run) = millis(System.nanoTime() - start)
      run += 1
    times

  private def atOnce(query: Query): Array[Double] =
    val ready = new CountDownLatch(1)
    val times = new Array[Array[Double]](Callers)
    val threads = Array.tabulate(Callers) { caller =>
      val mine = query.another()
      val thread = new Thread(() => {
        ready.await()
        val _ = timed(mine, caller, 50)
        times(caller) = timed(mine, caller, 250)
      })
      thread.start()
      thread
    }
    ready.countDown()
    threads.foreach(_.join())
    times.flatten

  private def scarlet(what: String, file: String): Query =
    val grouped =
      "select n_regionkey, count(*) as c from nation group by n_regionkey order by n_regionkey"
    what match
      case "parquet" =>
        shared(_ => count(Sql.run(grouped, Map("nation" -> scan(file)))))
      case "memory" =>
        val tables = Map("nation" -> table())
        shared(_ => count(Sql.run(grouped, tables)))
      case _ =>
        val statement: PreparedQuery = Sql.prepare(
          "select n_regionkey, count(*) as c from nation where n_nationkey <> ? " +
            "group by n_regionkey order by n_regionkey",
        )
        val tables = Map("nation" -> scan(file))
        shared { turn =>
          val params = Seq(SqlParam.Int((turn % Rows).toLong))
          count(statement.run(tables, params, QueryOptions.default))
        }

  private def shared(body: Int => Int): Query =
    new Query:
      def run(turn: Int): Int = body(turn)
      def another(): Query = this

  private def count(result: QueryResult): Int = result match
    case QueryResult.Rows(rows) => rows.collect().size
    case _ => 0

  private def scan(file: String): Dataset[Row] =
    Dataset.fromSource(
      ParquetReader.source(
        Paths.get(file),
        Vector(
          ColumnField("n_nationkey", ColumnKind.Int32),
          ColumnField("n_name", ColumnKind.Utf8),
          ColumnField("n_regionkey", ColumnKind.Int32),
          ColumnField("n_comment", ColumnKind.Utf8),
        ),
      ),
    )

  private def table(): Dataset[Row] =
    Dataset.fromColumns(
      Vector(
        Column.int32("n_nationkey", Array.tabulate(Rows)(identity)),
        Column.utf8("n_name", Array.tabulate(Rows)(row => s"nation $row")),
        Column.int32("n_regionkey", Array.tabulate(Rows)(_ % 5)),
        Column.utf8("n_comment", Array.tabulate(Rows)(row => s"a comment on nation $row")),
      ),
    )

  private def duckdb(what: String, file: String): Query =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    if what == "memory" then
      val statement = connection.createStatement()
      val _ = statement.execute(
        "create table nation as select i::integer n_nationkey, 'nation ' || i n_name, " +
          s"(i % 5)::integer n_regionkey, 'a comment on nation ' || i n_comment from range($Rows) t(i)",
      )
      statement.close()
    onConnection(connection, what, file)

  private def onConnection(connection: Connection, what: String, file: String): Query =
    val from = if what == "memory" then "nation" else s"read_parquet('$file')"
    val filter = if what == "prepared" then " where n_nationkey <> ?" else ""
    val text = "select n_regionkey, count(*) as c from " + from + filter +
      " group by n_regionkey order by n_regionkey"
    val prepared = Option.when(what == "prepared")(connection.prepareStatement(text))
    new Query:
      def run(turn: Int): Int = prepared match
        case Some(statement) =>
          statement.setInt(1, turn % Rows)
          drain(statement.executeQuery())
        case None =>
          val statement = connection.createStatement()
          try drain(statement.executeQuery(text))
          finally statement.close()

      def another(): Query = connection match
        case duck: org.duckdb.DuckDBConnection => onConnection(duck.duplicate(), what, file)
        case _ => this

  private def drain(rows: java.sql.ResultSet): Int =
    try
      var count = 0
      while rows.next() do
        val _ = rows.getInt(1)
        val _ = rows.getLong(2)
        count += 1
      count
    finally rows.close()

  private def parent(): Unit =
    val processes = sys.env.get("LATENCY_PROCESSES").flatMap(_.toIntOption).getOrElse(5)
    val engines = chosen("LATENCY_ENGINES", Engines)
    val cases = chosen("LATENCY_CASES", Cases)
    val file = Files.createTempFile("scarlet-latency", ".parquet")
    try
      ParquetWriter.write(table(), file)
      val turns =
        for
          _ <- (0 until processes).toVector
          what <- cases
          engine <- engines
        yield (engine, what) -> start(engine, what, file)
      println(("engine" +: "case" +: Numbers).mkString("\t"))
      for
        what <- cases
        engine <- engines
      do
        val runs = turns.collect { case (key, numbers) if key == (engine, what) => numbers }
        val width = runs.map(_.length).foldLeft(Numbers.length)(math.min)
        val medians = (0 until width).map { column =>
          show(quantile(runs.flatMap(_.lift(column)).toArray, 0.5))
        }
        println((engine +: what +: medians).mkString("\t"))
    finally
      val _ = Files.deleteIfExists(file)

  private def names(target: Path): Unit =
    val file = Files.createTempFile("scarlet-latency", ".parquet")
    val log = Files.createTempFile("scarlet-latency", ".log")
    try
      ParquetWriter.write(table(), file)
      val found = Cases.flatMap { what =>
        // The list must not feed itself, or a class that no query needs would stay in it.
        val flags = Vector("-Dscarlet.preload=false", s"-Xlog:class+load:file=$log:none")
        val _ = start("scarlet", what, file, flags)
        Files.readAllLines(log).asScala.toVector.flatMap(_.split(" ").headOption)
      }
      val own = Vector("com.ewoodbury.scarlet.", "net.sf.jsqlparser.", "scala.")
      val kept = found.distinct.filter { name =>
        // A hidden class of a lambda has a slash and cannot be loaded by name.
        own.exists(name.startsWith) && !name.contains("/") && !name.contains(".Latency")
      }
      val _ = Files.write(target, kept.asJava)
      println(s"${kept.size} classes in $target")
    finally
      val _ = Files.deleteIfExists(file)
      val _ = Files.deleteIfExists(log)

  private def chosen(name: String, all: Vector[String]): Vector[String] =
    sys.env.get(name).fold(all) { text =>
      val wanted = text.split(",").map(_.trim).toVector
      wanted.find(name => !all.exists(_ == name)) match
        case Some(other) =>
          throw new IllegalArgumentException(s"$name: $other is not one of ${all.mkString(", ")}")
        case None => wanted
    }

  private def start(
      engine: String,
      what: String,
      file: Path,
      more: Vector[String] = Vector.empty[String],
  ): Vector[Double] =
    val flags = sys.env.getOrElse("LATENCY_JVM", "").split(" ").filter(_.nonEmpty).toVector
    val command =
      Vector(Paths.get(System.getProperty("java.home"), "bin", "java").toString, "-Xmx1g") ++
        flags ++ more ++
        Vector(
          "-cp",
          classPath,
          "com.ewoodbury.scarlet.execution.Latency",
        ) ++
        Vector("child", engine, what, file.toAbsolutePath.toString)
    val process = new ProcessBuilder(command.asJava).redirectErrorStream(true).start()
    val output = new String(process.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
    if !process.waitFor(10, TimeUnit.MINUTES) then
      val _ = process.destroyForcibly()
    output.linesIterator
      .collectFirst { case line if line.startsWith("LATENCY ") => line.split(" ").toVector }
      .map(_.drop(1).map(_.toDouble))
      .getOrElse(throw new IllegalStateException(s"$engine $what failed:\n$output"))

  /** Inside sbt the property names only sbt, and the class loaders know the jars. */
  private def classPath: String =
    val loaders =
      Iterator.iterate(Option(getClass.getClassLoader))(_.flatMap(l => Option(l.getParent)))
    val jars = loaders.takeWhile(_.isDefined).flatten.collect {
      case loader: java.net.URLClassLoader => loader.getURLs.toVector
    }
    val found = jars.flatten.map(url => Paths.get(url.toURI).toString).toVector.distinct
    if found.isEmpty then System.getProperty("java.class.path")
    else found.mkString(java.io.File.pathSeparator)

  private def millis(nanos: Long): Double = nanos.toDouble / 1e6

  private def show(value: Double): String =
    if value >= 100 then String.format(Locale.ROOT, "%.0f", Double.box(value))
    else String.format(Locale.ROOT, "%.3f", Double.box(value))

  private def quantile(values: Array[Double], share: Double): Double =
    val sorted = values.sorted
    sorted(math.min(sorted.length - 1, (sorted.length * share).toInt))
