package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * The queries the allocation gate runs until PR #2206 lands the blind SQL and the shared bench
 * step. Each query is checked against DuckDB. `rowCount` is past one batch of 131072 rows, `v` is
 * null on every tenth row, and `e` is empty.
 *
 * Input rows are the rows of every table the query reads. A join counts both sides.
 */
object AllocationSlice:

  val rowCount: Int = 140000

  val joinCount: Int = 1024

  val warmups: Int = 2

  final case class Spec(name: String, sql: String, inputRows: Long, duckSql: String)

  def specs: Vector[Spec] =
    val rows = rowCount.toLong
    val both = rows + joinCount.toLong
    val scan = "range(0, " + rowCount.toString + ") t(i)"
    val nulled =
      "(select case when i % 10 = 0 then null else i end as v from " + scan + ")"
    Vector(
      Spec("count-star", "select count(*) from t", rows, "select count(*) from " + scan),
      Spec("count-value", "select count(v) from t", rows, "select count(v) from " + nulled),
      Spec("sum-k", "select sum(k) from t", rows, "select sum(i) from " + scan),
      Spec("min-k", "select min(k) from t", rows, "select min(i) from " + scan),
      Spec("max-k", "select max(k) from t", rows, "select max(i) from " + scan),
      Spec(
        "filter-count",
        "select count(*) from t where k % 3 = 0",
        rows,
        "select count(*) from " + scan + " where i % 3 = 0",
      ),
      Spec(
        "filter-sum",
        "select sum(k) from t where k % 3 = 0",
        rows,
        "select sum(i) from " + scan + " where i % 3 = 0",
      ),
      Spec(
        "distinct-s",
        "select count(distinct s) from t",
        rows,
        "select count(distinct case when i % 2 = 0 then 'a' else 'b' end) from " + scan,
      ),
      Spec(
        "distinct-k",
        "select count(distinct k) from t",
        rows,
        "select count(distinct i) from " + scan,
      ),
      Spec(
        "count-a",
        "select count(*) from t where s = 'a'",
        rows,
        "select count(*) from " + scan + " where i % 2 = 0",
      ),
      Spec(
        "count-b",
        "select count(*) from t where s = 'b'",
        rows,
        "select count(*) from " + scan + " where i % 2 <> 0",
      ),
      Spec(
        "sum-small",
        "select sum(k) from t where k < 1000",
        rows,
        "select sum(i) from " + scan + " where i < 1000",
      ),
      Spec(
        "join-count",
        "select count(*) from t inner join u on t.k = u.id",
        both,
        "select count(*) from " + scan + " inner join range(0, " + joinCount.toString +
          ") u(id) on i = id",
      ),
      Spec(
        "join-sum",
        "select sum(k) from t inner join u on t.k = u.id",
        both,
        "select sum(i) from " + scan + " inner join range(0, " + joinCount.toString +
          ") u(id) on i = id",
      ),
      Spec("empty-count", "select count(*) from e", 0L, "select count(*) from range(0, 0)"),
      Spec(
        "count-even",
        "select count(*) from t where k % 2 = 0",
        rows,
        "select count(*) from " + scan + " where i % 2 = 0",
      ),
      Spec(
        "sum-even",
        "select sum(k) from t where k % 2 = 0",
        rows,
        "select sum(i) from " + scan + " where i % 2 = 0",
      ),
      Spec(
        "filter-range",
        "select count(*) from t where k >= 10 and k < 50000",
        rows,
        "select count(*) from " + scan + " where i >= 10 and i < 50000",
      ),
      Spec("sum-v", "select sum(v) from t", rows, "select sum(v) from " + nulled),
      Spec("sum-plus", "select sum(k + 1) from t", rows, "select sum(i + 1) from " + scan),
      Spec(
        "many-key-spread",
        "select count(*) from (select k // 10000 as g, s, stddev_samp(k), avg(k) " +
          "from t group by k // 10000, s) q",
        rows,
        "select count(*) from (select i // 10000 as g, case when i % 2 = 0 then 'a' else 'b' end " +
          "as s, stddev_samp(i), avg(i) from " + scan + " group by 1, 2) q",
      ),
    )

  def tables(): Map[String, Dataset[Row]] =
    val k = Array.tabulate(rowCount)(_.toLong)
    val present = Array.tabulate(rowCount)(index => index % 10 != 0)
    val labels = Array.tabulate(rowCount)(index => if index % 2 == 0 then "a" else "b")
    val wide = Dataset.fromColumns(
      Vector(
        Column.int64("k", k),
        Column.nullableInt64("v", k, present),
        Column.utf8("s", labels),
      ),
    )
    val join = Dataset.fromColumns(
      Vector(Column.int64("id", Array.tabulate(joinCount)(_.toLong))),
    )
    val empty = Dataset.fromColumns(Vector(Column.int64("k", new Array[Long](0))))
    Map("t" -> wide, "u" -> join, "e" -> empty)

  def consume(sql: String, loaded: Map[String, Dataset[Row]]): Long =
    Sql.run(sql, loaded) match
      case QueryResult.Value(got, _) => got.getOrElse(-1L)
      case QueryResult.Rows(rows) =>
        rows.collect().foldLeft(0L)((count, _) => count + 1L)

  def duck(sql: String): Long =
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    val connection = java.sql.DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val rs = statement.executeQuery(sql)
        try if rs.next() then rs.getLong(1) else -1L
        finally rs.close()
      finally statement.close()
    finally connection.close()

  def withEngine[A](body: => A): A =
    val saved = EngineConfig.get
    try
      EngineConfig.set(
        saved.copy(
          threadPoolSize = 4,
          columnarBatchSize = 8192,
          columnarExecution = true,
          spillEnabled = false,
        ),
      )
      body
    finally EngineConfig.set(saved)

  /** Exit 1 when a budget fails or the measurement takes 90 seconds or more. */
  def main(args: Array[String]): Unit =
    val _ = args.length
    val started = System.nanoTime()
    val failed = withEngine {
      val file = AllocationBudget.parse(AllocationBudget.resourceText())
      if file.errors.nonEmpty then
        file.errors.foreach(line => System.err.println(line))
        true
      else
        val limits = file.rows.map(row => row.name -> row.bytesPerRow).toMap
        val loaded = tables()
        specs.foldLeft(false) { (acc, spec) =>
          val limit = limits.getOrElse(spec.name, 0L)
          val verdict = AllocationBudget.check(spec.name, limit, warmups, spec.inputRows) {
            val _ = consume(spec.sql, loaded)
          }
          acc || !verdict.passed
        }
    }
    val elapsed = (System.nanoTime() - started) / 1000000L
    println("ALLOC_CI_MS=" + elapsed.toString)
    if elapsed >= 90000L then
      System.err.println("allocation measurement exceeded 90 seconds")
      sys.exit(1)
    if failed then sys.exit(1)
