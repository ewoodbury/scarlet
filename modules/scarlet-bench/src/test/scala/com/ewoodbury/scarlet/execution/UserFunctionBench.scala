package com.ewoodbury.scarlet.execution

import java.lang.invoke.MethodHandles
import java.sql.Connection

import org.duckdb.{
  DuckDBDataChunkReader,
  DuckDBFunctions,
  DuckDBScalarFunction,
  DuckDBWritableVector,
}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}
import com.ewoodbury.scarlet.javaapi.{Columns, Table}
import com.ewoodbury.scarlet.javaapi.parquet.Parquet
import com.ewoodbury.scarlet.javaapi.sql.{Engine, SqlFunction, SqlFunctions}
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql as ScalaSql}

/** Timing of one Java function column against the same expression in SQL (assignment 1206). */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object UserFunctionBench:

  private val functions: Class[?] =
    Class.forName("com.ewoodbury.scarlet.execution.UserFunctionBench")

  def cheap(price: Double, discount: Double): Double =
    price * (1.0 - discount)

  def other1(x: Double): Double = x + 1.0
  def other2(x: Double): Double = x - 1.0
  def other3(x: Double): Double = x * 1.01
  def other4(x: Double): Double = x * 0.99
  def other5(x: Double): Double = x + 2.0
  def other6(x: Double): Double = x - 2.0
  def other7(x: Double): Double = x * 1.02
  def other8(x: Double): Double = x * 0.98
  def other9(x: Double): Double = x + 3.0
  def other10(x: Double): Double = x - 3.0
  def textScore(s: String): Double = s.length() * 0.5

  private def columnsFor(fields: Vector[ColumnField]): Columns =
    fields
      .foldLeft(Columns.builder()) { (builder, field) =>
        val name = field.name
        field.kind match
          case ColumnKind.Int32 => builder.int32(name)
          case ColumnKind.Int64 => builder.int64(name)
          case ColumnKind.Float32 => builder.float32(name)
          case ColumnKind.Float64 => builder.float64(name)
          case ColumnKind.Bool => builder.bool(name)
          case ColumnKind.Utf8 => builder.utf8(name)
          case ColumnKind.Decimal(precision, scale) => builder.decimal(name, precision, scale)
          case ColumnKind.Date => builder.date(name)
          case ColumnKind.Timestamp => builder.timestamp(name)
          case ColumnKind.Time => builder.time(name)
          case ColumnKind.Binary => builder.binary(name)
          case ColumnKind.Uuid => builder.uuid(name)
          case kind: ColumnKind.Nested => throw new IllegalArgumentException(kind.label)
          case ColumnKind.Unsupported(reason) => throw new IllegalArgumentException(reason)
      }
      .build()

  private def selected(settings: DuckDbProfile.Settings, name: String): Boolean =
    settings.query.split(',').iterator.map(_.trim).exists(_ == name)

  def wanted(settings: DuckDbProfile.Settings): Boolean =
    selected(settings, "UF1") || selected(settings, "UF2")

  def run(settings: DuckDbProfile.Settings, connection: Connection): Unit =
    val path =
      settings.dir.resolve("tpch-sf-" + settings.scale.toString).resolve("lineitem.parquet")
    val schema = DuckDbProfile.schemaOf(connection, path)
    if selected(settings, "UF1") then runInMemory(settings, connection, path, schema)
    if selected(settings, "UF2") then runFair(settings, connection, path, schema)
    println(s"UFBENCH done")

  private def runInMemory(
      settings: DuckDbProfile.Settings,
      connection: Connection,
      path: java.nio.file.Path,
      schema: Vector[ColumnField],
  ): Unit =
    val loadStarted = System.nanoTime()
    val loaded = Parquet.read(path, columnsFor(schema))
    val loadMs = (System.nanoTime() - loadStarted).toDouble / 1e6
    println(s"UFBENCH load_ms=${f(loadMs)} columns=${loaded.columnCount()}")
    val tables = new java.util.HashMap[String, Table]()
    tables.put("lineitem", loaded)
    val withCheap = SqlFunctions.builder().add("cheap", function("cheap"))
    val withOthers = (1 to 10).foldLeft(withCheap) { (builder, index) =>
      builder.add(s"other$index", function(s"other$index"))
    }
    val functions = withOthers.add("textScore", function("textScore")).build()
    val conf = EngineConfig.get.copy(
      threadPoolSize = settings.threads,
      defaultPartitions = settings.threads,
      columnarBatchSize = 8192,
      columnarExecution = true,
      spillEnabled = false,
    )
    val engine = Engine.createWithConfig(conf, functions)
    try
      def measure(label: String, sql: String): Unit =
        val timing = time(settings.warmup, settings.rounds) {
          count(engine.sql(sql, tables))
        }
        println(s"UFBENCH $label ms=${f(timing)} rounds=${settings.rounds}")
      val price = "cast(l_extendedprice as double)"
      val discount = "cast(l_discount as double)"
      measure("builtin_cheap", s"select $price * (1.0 - $discount) from lineitem")
      measure(
        "function_cheap",
        s"select cheap($price, $discount) from lineitem",
      )
      val others = (1 to 10).map(index => s"other$index($price) as o$index").mkString(", ")
      val othersBuiltin = (1 to 10)
        .map(index => s"$price + $index.0 as o$index")
        .mkString(", ")
      measure(
        "builtin_ten_then_cheap",
        s"select $othersBuiltin, $price * (1.0 - $discount) from lineitem",
      )
      measure(
        "function_ten_then_cheap",
        s"select $others, cheap($price, $discount) from lineitem",
      )
      measure("builtin_text", "select cast(length(l_shipmode) as double) * 0.5 from lineitem")
      measure("function_text", "select textScore(l_shipmode) from lineitem")
    finally engine.close()
    measureDuckDb(settings, connection, path)

  private def runFair(
      settings: DuckDbProfile.Settings,
      connection: Connection,
      path: java.nio.file.Path,
      schema: Vector[ColumnField],
  ): Unit =
    val source = Dataset.fromSource(ParquetReader.source(path, schema))
    val tables = Map("lineitem" -> source)
    val withCheap = SqlFunctions.builder().add("cheap", function("cheap"))
    val withOthers = (1 to 10).foldLeft(withCheap) { (builder, index) =>
      builder.add(s"other$index", function(s"other$index"))
    }
    val functions = withOthers.add("textScore", function("textScore")).build()
    def measureScala(label: String, sql: String): Unit =
      val timing = time(settings.warmup, settings.rounds) {
        countScala(ScalaSql.runWithFunctions(sql, tables, functions))
      }
      println(s"UFBENCH $label ms=${f(timing)} rounds=${settings.rounds}")
    val price = "cast(l_extendedprice as double)"
    val discount = "cast(l_discount as double)"
    measureScala(
      "fair_scarlet_builtin_cheap_source",
      s"select $price * (1.0 - $discount) from lineitem",
    )
    measureScala(
      "fair_scarlet_function_cheap_source",
      s"select cheap($price, $discount) from lineitem",
    )
    val others = (1 to 10).map(index => s"other$index($price) as o$index").mkString(", ")
    val othersBuiltin = (1 to 10)
      .map(index => s"$price + $index.0 as o$index")
      .mkString(", ")
    measureScala(
      "fair_scarlet_builtin_ten_then_cheap_source",
      s"select $othersBuiltin, $price * (1.0 - $discount) from lineitem",
    )
    measureScala(
      "fair_scarlet_function_ten_then_cheap_source",
      s"select $others, cheap($price, $discount) from lineitem",
    )
    measureScala(
      "fair_scarlet_builtin_text_source",
      "select cast(length(l_shipmode) as double) * 0.5 from lineitem",
    )
    measureScala("fair_scarlet_function_text_source", "select textScore(l_shipmode) from lineitem")
    measureDuckDbFair(settings, connection, path)

  private def countScala(result: QueryResult): Long =
    result match
      case QueryResult.Rows(rows) =>
        rows.collectColumns().iterator.map(_.rowCount.toLong).sum
      case QueryResult.Value(value, _) => value.getOrElse(0L)

  private def function(name: String): SqlFunction =
    SqlFunction.of(MethodHandles.lookup(), functions, name)

  private def count(result: com.ewoodbury.scarlet.javaapi.sql.QueryResult): Long =
    val cursor = result.openCursor()
    try
      var total = 0L
      while cursor.hasNext() do total += cursor.next().rowCount().toLong
      total
    finally cursor.close()

  private def time(warmup: Int, rounds: Int)(action: => Long): Double =
    (0 until warmup).foreach(_ => action)
    val samples = Vector
      .fill(rounds) {
        val started = System.nanoTime()
        val _ = action
        (System.nanoTime() - started).toDouble / 1e6
      }
      .sorted
    samples.lift(samples.length / 2).getOrElse(0.0)

  private def f(value: Double): String = java.lang.String.format("%.3f", Double.box(value))

  private def measureDuckDbFair(
      settings: DuckDbProfile.Settings,
      connection: Connection,
      path: java.nio.file.Path,
  ): Unit =
    try
      val quoted = path.toAbsolutePath.toString.replace("'", "''")
      val statement = connection.createStatement()
      try
        val _ = statement.execute(
          s"CREATE OR REPLACE VIEW lineitem_uf AS SELECT * FROM read_parquet('$quoted')",
        )
      finally statement.close()
      val price = "cast(l_extendedprice as double)"
      val discount = "cast(l_discount as double)"
      def queryTime(label: String, sql: String): Unit =
        val timing = time(settings.warmup, settings.rounds) {
          val stmt = connection.createStatement()
          try
            val rs = stmt.executeQuery(sql)
            try
              var total = 0L
              while rs.next() do total += 1L
              total
            finally rs.close()
          finally stmt.close()
        }
        println(s"UFBENCH $label ms=${f(timing)} rounds=${settings.rounds}")
      queryTime("fair_duckdb_builtin_cheap", s"select $price * (1.0 - $discount) from lineitem_uf")
      queryTime(
        "fair_duckdb_builtin_text",
        "select cast(length(l_shipmode) as double) * 0.5 from lineitem_uf",
      )
      val _ = DuckDBFunctions
        .scalarFunction()
        .withName("cheap_java")
        .withParameters(classOf[java.lang.Double], classOf[java.lang.Double])
        .withReturnType(classOf[java.lang.Double])
        .withVectorizedFunction(
          new DuckDBScalarFunction:
            override def apply(reader: DuckDBDataChunkReader, output: DuckDBWritableVector): Unit =
              val rows = reader.rowCount().toInt
              val prices = reader.vector(0)
              val discounts = reader.vector(1)
              var row = 0
              while row < rows do
                val at = row.toLong
                if prices.isNull(at) || discounts.isNull(at) then output.setNull(at)
                else output.setDouble(at, cheap(prices.getDouble(at), discounts.getDouble(at)))
                row += 1,
        )
        .register(connection)
      queryTime(
        "fair_duckdb_java_cheap",
        s"select cheap_java($price, $discount) from lineitem_uf",
      )
      try
        val _ = DuckDBFunctions
          .scalarFunction()
          .withName("text_java")
          .withParameters(classOf[String])
          .withReturnType(classOf[java.lang.Double])
          .withVectorizedFunction(
            new DuckDBScalarFunction:
              override def apply(
                  reader: DuckDBDataChunkReader,
                  output: DuckDBWritableVector,
              ): Unit =
                val rows = reader.rowCount().toInt
                val texts = reader.vector(0)
                var row = 0
                while row < rows do
                  val at = row.toLong
                  if texts.isNull(at) then output.setNull(at)
                  else output.setDouble(at, textScore(texts.getString(at)))
                  row += 1,
          )
          .register(connection)
        queryTime(
          "fair_duckdb_java_text",
          "select text_java(l_shipmode) from lineitem_uf",
        )
      catch
        case failed: Exception =>
          println(
            s"UFBENCH fair_duckdb_java_text unsupported ${failed.getClass.getSimpleName}: " +
              Option(failed.getMessage).getOrElse(""),
          )
    catch
      case failed: Exception =>
        println(
          s"UFBENCH fair_duckdb unsupported ${failed.getClass.getSimpleName}: " +
            Option(failed.getMessage).getOrElse(""),
        )

  private def measureDuckDb(
      settings: DuckDbProfile.Settings,
      connection: Connection,
      path: java.nio.file.Path,
  ): Unit =
    try
      val quoted = path.toAbsolutePath.toString.replace("'", "''")
      val statement = connection.createStatement()
      try
        val _ = statement.execute(
          s"CREATE OR REPLACE VIEW lineitem_uf AS SELECT * FROM read_parquet('$quoted')",
        )
      finally statement.close()
      val _ = DuckDBFunctions
        .scalarFunction()
        .withName("cheap_java")
        .withParameters(classOf[java.lang.Double], classOf[java.lang.Double])
        .withReturnType(classOf[java.lang.Double])
        .withVectorizedFunction(
          new DuckDBScalarFunction:
            override def apply(reader: DuckDBDataChunkReader, output: DuckDBWritableVector): Unit =
              val rows = reader.rowCount().toInt
              val prices = reader.vector(0)
              val discounts = reader.vector(1)
              var row = 0
              while row < rows do
                val at = row.toLong
                if prices.isNull(at) || discounts.isNull(at) then output.setNull(at)
                else output.setDouble(at, cheap(prices.getDouble(at), discounts.getDouble(at)))
                row += 1,
        )
        .register(connection)
      val price = "cast(l_extendedprice as double)"
      val discount = "cast(l_discount as double)"
      val query = s"select cheap_java($price, $discount) from lineitem_uf"
      val timing = time(settings.warmup, settings.rounds) {
        val stmt = connection.createStatement()
        try
          val rs = stmt.executeQuery(query)
          try
            var total = 0L
            while rs.next() do total += 1L
            total
          finally rs.close()
        finally stmt.close()
      }
      println(s"UFBENCH duckdb_java_function ms=${f(timing)}")
    catch
      case failed: Exception =>
        println(
          s"UFBENCH duckdb_java_function unsupported ${failed.getClass.getSimpleName}: " +
            Option(failed.getMessage).getOrElse(""),
        )
