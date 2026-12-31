package com.ewoodbury.scarlet.execution

import java.lang.invoke.MethodHandles
import java.sql.DriverManager

import org.duckdb.{
  DuckDBDataChunkReader,
  DuckDBFunctions,
  DuckDBScalarFunction,
  DuckDBWritableVector,
}

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.Cell
import com.ewoodbury.scarlet.javaapi.{Cursor, ScarletEngine, Table}
import com.ewoodbury.scarlet.javaapi.sql.{Engine, SqlFunction, SqlFunctions, TableFunctions}
import com.ewoodbury.scarlet.sql.*

/**
 * Assignment 1338: in-JVM Java UDF timings against the built-in expression equivalent, the
 * Dataset/Table function columns, DuckDB's Java scalar-function path, and a Spark harness.
 *
 * Run with:
 *
 * {{{
 * sbt -J-Xmx4g "scarlet-bench/Test/runMain com.ewoodbury.scarlet.execution.JavaUdfBench1338 [rows] [warmup] [rounds]"
 * }}}
 *
 * `rows` is a comma list (default `1000000,10000000`), `warmup` defaults to 2 and `rounds` to 5.
 * Reported times are the median of the timed rounds after warm-up. Every Scarlet case is measured
 * twice: once draining columnar batches (`_batches`) and once collecting rows (`_rows`), and the
 * correctness check requires both modes to return the same counts and values. DuckDB JDBC exposes
 * only row-at-a-time `ResultSet` consumption, so its cases report a single mode. DuckDB inputs
 * come from `range(n)` in both the built-in and Java-UDF queries, so no file load is measured.
 * Spark 4.0 is not installed on this host; `modules/scarlet-bench/spark-udf-1338.sh` is the
 * standalone harness for it.
 *
 * The bench lives in Test scope next to the other bench code: `scarlet-bench`'s Compile
 * configuration has no Scarlet dependencies, and adding them would need a `build.sbt` edit that
 * overlaps the open ScalaCheck assignment.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.NonUnitStatements"))
object JavaUdfBench1338:

  private val seed: Long = 1338L

  def risk(amount: Double, discount: Double): Double =
    amount * (1.0 - discount) + Math.exp(-discount * 5.0)

  def riskCountry(amount: Double, country: String): Double =
    amount / 100.0 + country.length() * 0.001

  def positive(amount: Double): Boolean = amount > 0.0

  private val riskBuiltin: String = "amount * (1.0 - discount) + exp(-discount * 5.0)"
  private val riskCountryBuiltin: String =
    "amount / 100.0 + cast(length(country) as double) * 0.001"

  def main(args: Array[String]): Unit =
    val rows = args
      .lift(0)
      .map(_.split(",").toVector.map(_.trim.toInt))
      .getOrElse(Vector(1000000, 10000000))
    val warmup = args.lift(1).map(_.toInt).getOrElse(2)
    val rounds = args.lift(2).map(_.toInt).getOrElse(5)
    println(
      s"UDF1338 machine=${System.getProperty("os.name")} arch=${System.getProperty("os.arch")} " +
        s"jvm=${System.getProperty("java.version")} threads=${Runtime.getRuntime().availableProcessors()} " +
        s"warmup=$warmup rounds=$rounds rows=${rows.mkString(",")}",
    )
    verifyCorrectness()
    rows.foreach(size => runSize(size, warmup, rounds))
    runDuckDb(rows.foldLeft(0)(math.max), warmup, rounds)
    println("UDF1338 done")

  private def runSize(size: Int, warmup: Int, rounds: Int): Unit =
    val (amounts, discounts, countries) = generate(size)
    val table = Table
      .builder()
      .float64("amount", amounts)
      .float64("discount", discounts)
      .utf8("country", countries)
      .build()
    val tables = new java.util.HashMap[String, Table]()
    tables.put("t", table)
    val functions = SqlFunctions
      .builder()
      .add("risk", function("risk"))
      .add("riskCountry", function("riskCountry"))
      .add("positive", function("positive"))
      .build()
    val engine = Engine.create(functions)
    try
      def measure(label: String, sql: String): Unit =
        val batches = median(warmup, rounds)(countSqlBatches(engine.sql(sql, tables)))
        println(
          s"UDF1338 rows=$size ${label}_batches ms=${f(batches)} rowsPerSec=${f(size * 1000.0 / batches)}",
        )
        val rows = median(warmup, rounds)(engine.sql(sql, tables).rows().length)
        println(
          s"UDF1338 rows=$size ${label}_rows ms=${f(rows)} rowsPerSec=${f(size * 1000.0 / rows)}",
        )
      measure("sql_builtin_risk", s"select $riskBuiltin from t")
      measure("sql_udf_risk", "select risk(amount, discount) from t")
      measure("sql_builtin_riskCountry", s"select $riskCountryBuiltin from t")
      measure("sql_udf_riskCountry", "select riskCountry(amount, country) from t")
      measure("sql_builtin_positive", "select amount from t where amount > 0.0")
      measure("sql_udf_positive", "select amount from t where positive(amount)")

      val dataset = Dataset.fromColumns(
        Vector(
          Column.float64("amount", amounts),
          Column.float64("discount", discounts),
          Column.utf8("country", countries),
        ),
      )
      def measureDataset(label: String, batches: => Int, rows: => Int): Unit =
        val batchMed = median(warmup, rounds)(batches)
        println(
          s"UDF1338 rows=$size ${label}_batches ms=${f(batchMed)} rowsPerSec=${f(size * 1000.0 / batchMed)}",
        )
        val rowMed = median(warmup, rounds)(rows)
        println(
          s"UDF1338 rows=$size ${label}_rows ms=${f(rowMed)} rowsPerSec=${f(size * 1000.0 / rowMed)}",
        )
      measureDataset(
        "dataset_withFunctionColumn_risk",
        countDatasetBatches(
          dataset.withFunctionColumn("score", function("risk"), "amount", "discount"),
        ),
        dataset.withFunctionColumn("score", function("risk"), "amount", "discount").collect().size,
      )
      measureDataset(
        "dataset_filterFunction_positive",
        countDatasetBatches(dataset.filterFunction(function("positive"), "amount")),
        dataset.filterFunction(function("positive"), "amount").collect().size,
      )
      val collector = ScarletEngine.create()
      try
        measureDataset(
          "table_withColumn_risk",
          countTableBatches(
            collector,
            TableFunctions.withColumn(table, "score", function("risk"), "amount", "discount"),
          ),
          collector
            .collect(
              TableFunctions.withColumn(table, "score", function("risk"), "amount", "discount"),
            )
            .length,
        )
        measureDataset(
          "table_filter_positive",
          countTableBatches(
            collector,
            TableFunctions.filter(table, function("positive"), "amount"),
          ),
          collector.collect(TableFunctions.filter(table, function("positive"), "amount")).length,
        )
      finally collector.close()
    finally engine.close()

  private def runDuckDb(size: Int, warmup: Int, rounds: Int): Unit =
    try
      Class.forName("org.duckdb.DuckDBDriver")
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val amount = "(i % 1000) * 1.37"
        val discount = "(i % 97) / 100.0"
        println(
          "UDF1338 duckdb consumption=JDBC ResultSet (row-at-a-time); DuckDB JDBC has no batch " +
            "cursor, so no batch/row split is reported",
        )
        def scalar(name: String, compute: (Double, Double) => Double): Unit =
          val _ = DuckDBFunctions
            .scalarFunction()
            .withName(name)
            .withParameters(classOf[java.lang.Double], classOf[java.lang.Double])
            .withReturnType(classOf[java.lang.Double])
            .withVectorizedFunction(
              new DuckDBScalarFunction:
                override def apply(
                    reader: DuckDBDataChunkReader,
                    output: DuckDBWritableVector,
                ): Unit =
                  val count = reader.rowCount().toInt
                  val amounts = reader.vector(0)
                  val discounts = reader.vector(1)
                  var row = 0
                  while row < count do
                    val at = row.toLong
                    if amounts.isNull(at) || discounts.isNull(at) then output.setNull(at)
                    else
                      output.setDouble(at, compute(amounts.getDouble(at), discounts.getDouble(at)))
                    row += 1,
            )
            .register(connection)
        scalar("risk_java", (amount, discount) => risk(amount, discount))
        def measure(label: String, sql: String): (Double, Double) =
          var sum = 0.0
          val med = median(warmup, rounds) {
            val statement = connection.createStatement()
            try
              val result = statement.executeQuery(sql)
              try
                sum = if result.next() then result.getDouble(1) else 0.0
                sum
              finally result.close()
            finally statement.close()
          }
          println(
            s"UDF1338 duckdb rows=$size $label ms=${f(med)} rowsPerSec=${f(size * 1000.0 / med)} sum=$sum",
          )
          (med, sum)
        val builtin = measure(
          "builtin_risk",
          s"select sum($amount * (1.0 - $discount) + exp(-$discount * 5.0)) from range($size) tbl(i)",
        )
        val javaUdf = measure(
          "java_risk",
          s"select sum(risk_java($amount, $discount)) from range($size) tbl(i)",
        )
        val expected = (0 until math.min(size, 1000)).foldLeft(0.0) { (total, i) =>
          total + risk((i % 1000) * 1.37, (i % 97) / 100.0)
        }
        val partial = measure(
          "java_risk_first_1000",
          s"select sum(risk_java($amount, $discount)) from range(1000) tbl(i)",
        )
        require(
          math.abs(partial._2 - expected) <= 1e-9 * math.max(1.0, expected.abs),
          s"DuckDB Java UDF sum ${partial._2} differs from Java reference $expected",
        )
        println(
          s"UDF1338 duckdb rows=$size javaOverBuiltin=${f(javaUdf._1 / builtin._1)} builtinSum=${builtin._2} javaSum=${javaUdf._2}",
        )
      finally connection.close()
    catch
      case failed: Exception =>
        println(
          s"UDF1338 duckdb unsupported ${failed.getClass.getSimpleName}: ${Option(failed.getMessage).getOrElse("")}",
        )

  def verifyCorrectnessForTest(): Unit = verifyCorrectness()

  private def verifyCorrectness(): Unit =
    val (amounts, discounts, countries) = generate(200)
    val table = Table
      .builder()
      .float64("amount", amounts)
      .float64("discount", discounts)
      .utf8("country", countries)
      .build()
    val tables = new java.util.HashMap[String, Table]()
    tables.put("t", table)
    val functions = SqlFunctions
      .builder()
      .add("risk", function("risk"))
      .add("riskCountry", function("riskCountry"))
      .add("positive", function("positive"))
      .build()
    val engine = Engine.create(functions)
    try
      val rows = engine
        .sql(
          "select amount, discount, risk(amount, discount), riskCountry(amount, country) from t order by amount",
          tables,
        )
        .rows()
      require(rows.length == 200, s"expected 200 rows, got ${rows.length}")
      rows.foreach { row =>
        val values = row.values()
        require(values.length == 4, s"expected 4 columns, got ${values.length}")
        require(
          close(asDouble(values(2)), risk(asDouble(values(0)), asDouble(values(1)))),
          "SQL risk mismatch",
        )
      }
      val kept = engine.sql("select amount from t where positive(amount)", tables).rows().length
      val expectedKept = amounts.count(_ > 0.0)
      require(kept == expectedKept, s"positive kept $kept, expected $expectedKept")
      // The batch and row modes of the same SQL must agree on counts and values.
      val batchRows = cursorRows(
        engine
          .sql(
            "select amount, discount, risk(amount, discount), riskCountry(amount, country) from t order by amount",
            tables,
          )
          .openCursor(),
      )
      require(
        rows.length == batchRows.length,
        s"SQL batch and row modes disagree on row count: ${batchRows.length} vs ${rows.length}",
      )
      rows.zip(batchRows).zipWithIndex.foreach { case ((rowMode, batchMode), index) =>
        require(
          sameValues(rowMode.values(), batchMode.values()),
          s"SQL batch and row modes disagree at $index",
        )
      }
      val dataset = Dataset.fromColumns(
        Vector(Column.float64("amount", amounts), Column.float64("discount", discounts)),
      )
      val scored = dataset
        .withFunctionColumn("score", function("risk"), "amount", "discount")
        .collect()
        .toVector
      scored.zipWithIndex.foreach { (row, index) =>
        row.cells.lastOption match
          case Some(Cell.Float64(value)) =>
            require(
              close(value, risk(amounts(index), discounts(index))),
              s"withFunctionColumn risk mismatch at $index",
            )
          case other => throw new AssertionError(s"expected Float64 score, got $other")
      }
      val filtered = dataset.filterFunction(function("positive"), "amount").collect().size
      require(filtered == expectedKept, s"filterFunction kept $filtered, expected $expectedKept")
      // The batch and row modes of the same Dataset must agree on counts and score values.
      val batchScores = batchDoubles(
        dataset.withFunctionColumn("score", function("risk"), "amount", "discount"),
        2,
      )
      require(
        scored.length == batchScores.length,
        s"Dataset batch and row modes disagree on row count: ${batchScores.length} vs ${scored.length}",
      )
      scored.zip(batchScores).zipWithIndex.foreach { case ((row, score), index) =>
        row.cells.lastOption match
          case Some(Cell.Float64(value)) =>
            require(
              score.exists(close(value, _)),
              s"Dataset batch and row modes disagree on score at $index",
            )
          case Some(Cell.Null) =>
            require(score.isEmpty, s"Dataset batch and row modes disagree on null score at $index")
          case other =>
            throw new AssertionError(s"expected Float64 or null score, got $other")
      }
      // The batch and row modes of the same Java Table must agree on counts and values.
      val collector = ScarletEngine.create()
      try
        val withScore =
          TableFunctions.withColumn(table, "score", function("risk"), "amount", "discount")
        val tableRows = collector.collect(withScore)
        val tableBatch = cursorRows(collector.openCursor(withScore))
        require(
          tableRows.length == tableBatch.length,
          s"Table batch and row modes disagree on row count: ${tableBatch.length} vs ${tableRows.length}",
        )
        tableRows.zip(tableBatch).zipWithIndex.foreach { case ((rowMode, batchMode), index) =>
          require(
            sameValues(rowMode.values(), batchMode.values()),
            s"Table batch and row modes disagree at $index",
          )
        }
      finally collector.close()
      println("UDF1338 correctness ok")
    finally engine.close()

  private def generate(size: Int): (Array[Double], Array[Double], Array[String]) =
    val amounts = new Array[Double](size)
    val discounts = new Array[Double](size)
    val countries = new Array[String](size)
    val names = Array("US", "GB", "DE", "FR", "JP")
    var state = seed
    var index = 0
    while index < size do
      state = state * 6364136223846793005L + 1442695040888963407L
      amounts(index) = ((state >>> 33) % 100000L).toDouble / 100.0 - 500.0
      discounts(index) = ((state >>> 11) % 97L).toDouble / 100.0
      countries(index) = names(((state >>> 7) % names.length).toInt)
      index += 1
    (amounts, discounts, countries)

  private def function(name: String): SqlFunction =
    SqlFunction.of(
      MethodHandles.lookup(),
      Class.forName("com.ewoodbury.scarlet.execution.JavaUdfBench1338"),
      name,
    )

  /** Counts rows by draining the SQL result's columnar batches, then closes the cursor. */
  private def countSqlBatches(result: com.ewoodbury.scarlet.javaapi.sql.QueryResult): Int =
    val cursor = result.openCursor()
    try countRows(cursor)
    finally cursor.close()

  /** Counts rows by draining the Java engine's columnar batches for `table`. */
  private def countTableBatches(collector: ScarletEngine, table: Table): Int =
    val cursor = collector.openCursor(table)
    try countRows(cursor)
    finally cursor.close()

  /** Counts rows by draining `dataset`'s columnar batches. */
  private def countDatasetBatches(dataset: Dataset[com.ewoodbury.scarlet.core.Row]): Int =
    val cursor = dataset.openColumns()
    try
      var total = 0
      while cursor.hasNext do total += cursor.next().rowCount
      total
    finally cursor.close()

  private def countRows(cursor: Cursor): Int =
    var total = 0
    while cursor.hasNext() do total += cursor.next().rowCount()
    total

  /** Drains a cursor into rows, in batch order, then closes it. */
  private def cursorRows(cursor: Cursor): Array[com.ewoodbury.scarlet.javaapi.Row] =
    val rows = new java.util.ArrayList[com.ewoodbury.scarlet.javaapi.Row]()
    try
      while cursor.hasNext() do
        val batch = cursor.next()
        var index = 0
        while index < batch.rowCount() do
          rows.add(batch.row(index))
          index += 1
    finally cursor.close()
    rows.toArray(new Array[com.ewoodbury.scarlet.javaapi.Row](0))

  /** The doubles at `ordinal` from a batch-mode run, `None` where the row is absent. */
  private def batchDoubles(
      dataset: Dataset[com.ewoodbury.scarlet.core.Row],
      ordinal: Int,
  ): Vector[Option[Double]] =
    val cursor = dataset.openColumns()
    try
      var out: Vector[Option[Double]] = Vector.empty
      while cursor.hasNext do
        val batch = cursor.next()
        val values = batch.doubles(ordinal)
        val present = batch.presence(ordinal)
        var index = 0
        while index < batch.rowCount do
          out = out :+ (if present(index) then Some(values(index)) else None)
          index += 1
      out
    finally cursor.close()

  private def sameValues(left: Array[Object], right: Array[Object]): Boolean =
    left.length == right.length && left.zip(right).forall {
      case (a: java.lang.Double, b: java.lang.Double) => close(a.doubleValue(), b.doubleValue())
      case (a, b) => a == b
    }

  private def median[T](warmup: Int, rounds: Int)(action: => T): Double =
    (0 until warmup).foreach(_ => action)
    val samples = Vector
      .fill(rounds) {
        val started = System.nanoTime()
        val _ = action
        (System.nanoTime() - started).toDouble / 1e6
      }
      .sorted
    samples.lift(samples.length / 2).getOrElse(0.0)

  private def asDouble(value: Any): Double =
    value match
      case boxed: java.lang.Double => boxed.doubleValue()
      case other =>
        throw new AssertionError(s"expected Double cell, got ${other.getClass.getSimpleName}")

  private def close(left: Double, right: Double): Boolean =
    left == right || math.abs(left - right) <= 1e-9 * math.max(1.0, math.abs(right))

  private def f(value: Double): String = java.lang.String.format("%.3f", Double.box(value))
