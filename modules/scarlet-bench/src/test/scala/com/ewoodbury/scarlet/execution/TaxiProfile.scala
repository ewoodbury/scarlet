package com.ewoodbury.scarlet.execution

import java.nio.file.Path
import java.sql.{Connection, DriverManager, ResultSet, Types}
import java.time.{LocalDate, LocalDateTime, ZoneOffset}

import scala.util.Try

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.LocalTaskScheduler
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1603, part `taxi`. Times 15 analyst questions on three months of New York yellow
 * taxi trips and compares each answer with DuckDB.
 *
 * The files are the NYC TLC yellow trip records for December 2024, January 2025, and February
 * 2025, published for download on the TLC trip-record page. TLC did not create the data and does
 * not warrant its accuracy. They stay on the bench host (`TAXI_DIR`, default
 * `/tmp/opencode/taxi-1603`) and are not in this repository. January 2025 adds
 * `cbd_congestion_fee`. December 2024 has no such column, so the shared questions project the
 * common columns and `t14` reads the new column only on the months that have it.
 *
 * `scarlet-bench` tests are not in the pull-request job, and this main is not a suite, so CI does
 * not run these queries. `PROFILE_THREADS` defaults to 1. Fares in these files are exact cents, so
 * an average is a sum of `round(amount * 100)` cents and a count. Trip time is whole milliseconds
 * from `epoch_ms`. A refusal is counted and is not a failure.
 */
object TaxiProfile:

  private val months: Vector[(String, String)] = Vector(
    "dec" -> "yellow_tripdata_2024-12.parquet",
    "jan" -> "yellow_tripdata_2025-01.parquet",
    "feb" -> "yellow_tripdata_2025-02.parquet",
  )

  /** Distance buckets. A null or other non-matching distance is bucket 5. */
  private val Bucket: String =
    """CASE
      |  WHEN trip_distance < 1 THEN 0
      |  WHEN trip_distance < 2 THEN 1
      |  WHEN trip_distance < 5 THEN 2
      |  WHEN trip_distance < 10 THEN 3
      |  WHEN trip_distance >= 10 THEN 4
      |  ELSE 5
      |END""".stripMargin

  final case class Outcome(name: String, scarletMs: Long, duckMs: Long, rows: Int, status: String)

  def main(args: Array[String]): Unit =
    val dir = Path.of(sys.env.getOrElse("TAXI_DIR", "/tmp/opencode/taxi-1603"))
    val threads = math.max(
      1,
      sys.env.get("PROFILE_THREADS").flatMap(_.toIntOption).getOrElse(1),
    )
    val picked = selected()
    val savedConf = EngineConfig.get
    val savedRuntime = ScarletRuntime.get
    val scheduler = new LocalTaskScheduler(threads)
    try
      EngineConfig.set(
        savedConf.copy(
          threadPoolSize = threads,
          columnarBatchSize = 8192,
          defaultPartitions = threads,
          columnarExecution = true,
          spillEnabled = false,
        ),
      )
      ScarletRuntime.set(savedRuntime.copy(scheduler = scheduler))
      val _ = Class.forName("org.duckdb.DuckDBDriver")
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        statement.execute(s"SET threads TO $threads")
        statement.execute("SET enable_progress_bar = false")
        val loaded = load(dir, statement)
        val outcomes = picked.map((name, sql) => one(name, sql, loaded, connection))
        outcomes.foreach(printOutcome)
        val failed = outcomes.filter(item => failedStatus(item.status))
        println(
          s"SUMMARY agreed=${count(outcomes, "agreed")} refused=${count(outcomes, "refused")} " +
            s"differed=${count(outcomes, "differed")} crashed=${count(outcomes, "crashed")} " +
            s"rows=${picked.size} threads=$threads",
        )
        if failed.nonEmpty then sys.exit(1)
      finally connection.close()
    finally
      try scheduler.shutdown()
      finally
        EngineConfig.set(savedConf)
        ScarletRuntime.set(savedRuntime)

  /** `TAXI_ONLY` is a comma-separated list of question names. */
  private def selected(): Vector[(String, String)] =
    val all = questions()
    sys.env.get("TAXI_ONLY") match
      case Some(text) if text.nonEmpty =>
        val wanted = text.split(',').iterator.map(_.trim).toVector
        val picked = all.filter((name, _) => wanted.contains(name))
        if picked.size != wanted.size then
          throw new IllegalArgumentException("TAXI_ONLY names a missing question")
        picked
      case _ => all

  /** `round(amount * 100)` cents. These files store fares as exact cents. */
  private val FareCents: String = "sum(cast(round(fare_amount * 100) as bigint))"

  private val TipCents: String = "sum(cast(round(tip_amount * 100) as bigint))"

  private val TotalCents: String = "sum(cast(round(total_amount * 100) as bigint))"

  private def questions(): Vector[(String, String)] = Vector(
    "t01" -> trips(
      """SELECT dow, hour, count(*) AS trips
        |FROM (
        |  SELECT date_part('dow', pickup) AS dow, date_part('hour', pickup) AS hour
        |  FROM trips
        |) parts
        |GROUP BY dow, hour""".stripMargin,
      "tpep_pickup_datetime AS pickup",
    ),
    "t02" -> trips(
      s"""SELECT bucket, count(fare_amount) AS trips, $FareCents AS fare_cents
         |FROM (
         |  SELECT fare_amount, $Bucket AS bucket
         |  FROM trips
         |) labeled
         |GROUP BY bucket""".stripMargin,
      "trip_distance, fare_amount",
    ),
    "t03" -> trips(
      """SELECT pulocationid, dolocationid, trips
        |FROM (
        |  SELECT pulocationid, dolocationid, count(*) AS trips
        |  FROM trips
        |  GROUP BY pulocationid, dolocationid
        |) pairs
        |ORDER BY trips DESC, pulocationid, dolocationid
        |LIMIT 20""".stripMargin,
      "pulocationid, dolocationid",
    ),
    "t04" -> trips(
      """SELECT y, m, d, trips, sum(trips) OVER (ORDER BY y, m, d) AS running
        |FROM (
        |  SELECT date_part('year', pickup) AS y, date_part('month', pickup) AS m,
        |    date_part('day', pickup) AS d, count(*) AS trips
        |  FROM trips
        |  GROUP BY date_part('year', pickup), date_part('month', pickup), date_part('day', pickup)
        |) days""".stripMargin,
      "tpep_pickup_datetime AS pickup",
    ),
    "t05" -> trips(
      """SELECT min(millis) AS p95_ms
        |FROM (
        |  SELECT millis, percent_rank() OVER (ORDER BY millis) AS p
        |  FROM (
        |    SELECT epoch_ms(dropoff) - epoch_ms(pickup) AS millis
        |    FROM trips
        |    WHERE epoch_ms(dropoff) - epoch_ms(pickup) >= 0
        |      AND epoch_ms(dropoff) - epoch_ms(pickup) < 86400000
        |  ) durations
        |) ranked
        |WHERE p >= 0.95""".stripMargin,
      "tpep_pickup_datetime AS pickup, tpep_dropoff_datetime AS dropoff",
    ),
    "t06" -> trips(
      """SELECT sum(gap_ms) AS gap_ms, count(*) AS gaps
        |FROM (
        |  SELECT epoch_ms(pickup) - epoch_ms(prev) AS gap_ms
        |  FROM (
        |    SELECT pickup,
        |      lag(pickup) OVER (
        |        PARTITION BY date_part('year', pickup), date_part('month', pickup),
        |          date_part('day', pickup)
        |        ORDER BY pickup
        |      ) AS prev
        |    FROM trips
        |  ) ordered
        |  WHERE prev IS NOT NULL
        |    AND epoch_ms(pickup) - epoch_ms(prev) >= 0
        |    AND epoch_ms(pickup) - epoch_ms(prev) < 21600000
        |) gaps""".stripMargin,
      "tpep_pickup_datetime AS pickup",
    ),
    "t07" -> trips(
      """SELECT count(*) AS trips,
        |  sum(CASE WHEN passenger_count IS NULL THEN 1 ELSE 0 END) AS null_passengers,
        |  sum(CASE WHEN airport_fee IS NULL THEN 1 ELSE 0 END) AS null_airport,
        |  sum(CASE WHEN store_and_fwd_flag IS NULL THEN 1 ELSE 0 END) AS null_flag
        |FROM trips""".stripMargin,
      "passenger_count, airport_fee, store_and_fwd_flag",
    ),
    "t08" -> trips(
      """SELECT pulocationid, fare_amount
        |FROM trips
        |WHERE trip_distance < 0 AND trip_distance > 0""".stripMargin,
      "pulocationid, fare_amount, trip_distance",
    ),
    "t09" -> trips(
      """SELECT
        |  sum(CASE WHEN fare_amount < 0 THEN 1 ELSE 0 END) AS neg_fare,
        |  sum(CASE WHEN total_amount < 0 THEN 1 ELSE 0 END) AS neg_total,
        |  sum(CASE WHEN dropoff < pickup THEN 1 ELSE 0 END) AS drop_before,
        |  sum(CASE WHEN trip_distance = 0 THEN 1 ELSE 0 END) AS zero_distance
        |FROM trips""".stripMargin,
      "fare_amount, total_amount, tpep_pickup_datetime AS pickup, " +
        "tpep_dropoff_datetime AS dropoff, trip_distance",
    ),
    "t10" -> trips(
      s"""SELECT payment_type, count(*) AS trips, $FareCents AS fare_cents, $TipCents AS tip_cents
         |FROM trips
         |GROUP BY payment_type""".stripMargin,
      "payment_type, fare_amount, tip_amount",
    ),
    "t11" -> trips(
      s"""SELECT hour, count(*) AS trips, $FareCents AS fare_cents
         |FROM (
         |  SELECT date_part('hour', pickup) AS hour, fare_amount
         |  FROM trips
         |  WHERE trip_distance >= 10
         |) long_trips
         |GROUP BY hour""".stripMargin,
      "tpep_pickup_datetime AS pickup, fare_amount, trip_distance",
    ),
    "t12" -> trips(
      """SELECT passenger_count, count(*) AS trips
        |FROM trips
        |GROUP BY passenger_count""".stripMargin,
      "passenger_count",
    ),
    "t13" -> trips(
      s"""SELECT y, m, d, $TotalCents AS revenue_cents, count(*) AS trips
         |FROM (
         |  SELECT date_part('year', pickup) AS y, date_part('month', pickup) AS m,
         |    date_part('day', pickup) AS d, total_amount
         |  FROM trips
         |) days
         |GROUP BY y, m, d""".stripMargin,
      "tpep_pickup_datetime AS pickup, total_amount",
    ),
    "t14" ->
      """SELECT month, count(*) AS trips,
        |  sum(CASE WHEN fee IS NULL THEN 1 ELSE 0 END) AS null_fee,
        |  sum(cast(round(fee * 100) as bigint)) AS fee_cents
        |FROM (
        |  SELECT 'jan' AS month, cbd_congestion_fee AS fee FROM jan
        |  UNION ALL
        |  SELECT 'feb', cbd_congestion_fee FROM feb
        |) fees
        |GROUP BY month""".stripMargin,
    "t15" ->
      """SELECT month, count(*) AS trips
        |FROM (SELECT 'dec' AS month FROM dec) labeled
        |GROUP BY month
        |UNION ALL
        |SELECT month, count(*) AS trips
        |FROM (SELECT 'jan' AS month FROM jan) labeled
        |GROUP BY month
        |UNION ALL
        |SELECT month, count(*) AS trips
        |FROM (SELECT 'feb' AS month FROM feb) labeled
        |GROUP BY month""".stripMargin,
  )

  /**
   * Substitutes a three-month projection for each `FROM trips`. Only `columns` are read.
   * `AS pickup` and `AS dropoff` apply to the first branch.
   */
  private def trips(body: String, columns: String): String =
    val rest = columns.replace(" AS pickup", "").replace(" AS dropoff", "")
    val union =
      s"""SELECT $columns
         |FROM dec
         |UNION ALL
         |SELECT $rest
         |FROM jan
         |UNION ALL
         |SELECT $rest
         |FROM feb""".stripMargin
    val derived = "FROM (\n" + union + "\n) trips"
    if !body.contains("FROM trips") then
      throw new IllegalArgumentException("a taxi question did not read trips")
    body.replace("FROM trips", derived)

  private def failedStatus(status: String): Boolean =
    status.startsWith("differed") || status.startsWith("crashed")

  private def count(outcomes: Vector[Outcome], kind: String): Int =
    outcomes.count(item => item.status == kind || item.status.startsWith(kind))

  private def one(
      name: String,
      sql: String,
      tables: Map[String, Dataset[Row]],
      connection: Connection,
  ): Outcome =
    println(s"START $name")
    System.out.flush()
    val scarletStarted = System.nanoTime()
    Try(scarletRows(sql, tables)) match
      case scala.util.Failure(thrown) =>
        val elapsed = millis(scarletStarted)
        thrown match
          case _: IllegalArgumentException =>
            val text = Option(thrown.getMessage).getOrElse("refused")
            Outcome(name, elapsed, 0L, 0, s"refused: ${text.take(160)}")
          case other =>
            val text = Option(other.getMessage).getOrElse(other.getClass.getSimpleName)
            Outcome(name, elapsed, 0L, 0, s"crashed: ${text.take(160)}")
      case scala.util.Success(found) =>
        val scarletMs = millis(scarletStarted)
        val duckStarted = System.nanoTime()
        Try(duckRows(connection, sql)) match
          case scala.util.Failure(thrown) =>
            val text = Option(thrown.getMessage).getOrElse("duck failed")
            Outcome(name, scarletMs, millis(duckStarted), found.size, s"crashed: ${text.take(160)}")
          case scala.util.Success(wanted) =>
            val duckMs = millis(duckStarted)
            val status = if found == wanted then "agreed" else differ(found, wanted)
            Outcome(name, scarletMs, duckMs, found.size, status)

  private def printOutcome(outcome: Outcome): Unit =
    println(
      s"${outcome.name}\t${outcome.scarletMs}\t${outcome.duckMs}\t${outcome.rows}\t${outcome.status}",
    )
    System.out.flush()

  private def millis(started: Long): Long = (System.nanoTime() - started) / 1000000L

  private def load(dir: Path, statement: java.sql.Statement): Map[String, Dataset[Row]] =
    months.map { (name, file) =>
      val path = dir.resolve(file).toAbsolutePath.toString
      statement.execute(s"CREATE VIEW $name AS SELECT * FROM read_parquet('$path')")
      name -> Dataset.fromSource(ParquetReader.source(Path.of(path)))
    }.toMap

  private def scarletRows(sql: String, tables: Map[String, Dataset[Row]]): Vector[String] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(result) =>
        result.collect().iterator.map(row => row.cells.map(cellText).mkString("\t")).toVector.sorted
      case QueryResult.Value(result, _) =>
        val text = result match
          case Some(value) => value.toString
          case None => "null"
        Vector(text)

  private def duckRows(connection: Connection, sql: String): Vector[String] =
    val result = connection.createStatement().executeQuery(sql)
    try
      val width = result.getMetaData.getColumnCount
      val types = Array.tabulate(width)(index => result.getMetaData.getColumnType(index + 1))
      Iterator
        .continually(result)
        .takeWhile(_.next())
        .map { row =>
          Iterator.range(0, width).map(index => duckField(row, index + 1, types(index))).mkString(
            "\t",
          )
        }
        .toVector
        .sorted
    finally result.close()

  private def duckField(row: ResultSet, column: Int, kind: Int): String =
    kind match
      case Types.BIGINT | Types.INTEGER | Types.SMALLINT | Types.TINYINT =>
        val value = row.getLong(column)
        if row.wasNull then "null" else value.toString
      case Types.DECIMAL | Types.NUMERIC =>
        val value = row.getBigDecimal(column)
        if row.wasNull then "null" else plain(value)
      case Types.DOUBLE | Types.FLOAT | Types.REAL =>
        val value = row.getDouble(column)
        if row.wasNull then "null" else plain(java.math.BigDecimal.valueOf(value))
      case Types.DATE =>
        val value = row.getDate(column)
        if row.wasNull then "null" else value.toLocalDate.toString
      case Types.TIMESTAMP =>
        val value = row.getTimestamp(column)
        if row.wasNull then "null"
        else
          val instant = value.toInstant
          microsText(instant.getEpochSecond * 1000000L + instant.getNano / 1000L)
      case Types.BOOLEAN | Types.BIT =>
        val value = row.getBoolean(column)
        if row.wasNull then "null" else value.toString
      case _ =>
        val text = row.getString(column)
        if row.wasNull then "null" else text

  private def cellText(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(value) => value.toString
    case Cell.Int64(value) => value.toString
    case Cell.Float64(value) => plain(java.math.BigDecimal.valueOf(value))
    case Cell.Float32(value) => plain(java.math.BigDecimal.valueOf(value.toDouble))
    case Cell.Bool(value) => value.toString
    case Cell.Utf8(value) => value
    case Cell.Date(days) => LocalDate.ofEpochDay(days.toLong).toString
    case Cell.Timestamp(micros) => microsText(micros)
    case Cell.Time(micros) => micros.toString
    case Cell.Decimal(_, scale, unscaled) => plain(java.math.BigDecimal.valueOf(unscaled, scale))
    case Cell.WideDecimal(_, scale, unscaled) => plain(new java.math.BigDecimal(unscaled, scale))
    case Cell.Binary(_) => "binary"
    case Cell.Uuid(msb, lsb) => s"$msb:$lsb"
    case Cell.Struct(row) => row.cells.map(cellText).mkString(",")
    case Cell.List(values) => values.map(cellText).mkString(",")
    case Cell.Map(entries) =>
      entries.map((key, item) => cellText(key) + ":" + cellText(item)).mkString(",")

  private def microsText(micros: Long): String =
    val seconds = Math.floorDiv(micros, 1000000L)
    val nanos = Math.floorMod(micros, 1000000L).toInt * 1000
    LocalDateTime.ofEpochSecond(seconds, nanos, ZoneOffset.UTC).toString

  private def plain(value: java.math.BigDecimal): String = value.stripTrailingZeros.toPlainString

  private def differ(found: Vector[String], wanted: Vector[String]): String =
    val mismatch = found.iterator.zip(wanted.iterator).zipWithIndex.collectFirst {
      case ((left, right), at) if left != right =>
        s"differed at $at scarlet ${clip(left)} duck ${clip(right)}"
    }
    mismatch match
      case Some(text) => text
      case None => s"differed scarlet ${found.size} duck ${wanted.size}"

  private def clip(text: String): String = if text.length <= 160 then text else text.take(160)
