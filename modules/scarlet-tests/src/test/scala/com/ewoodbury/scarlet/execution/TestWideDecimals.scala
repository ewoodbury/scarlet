package com.ewoodbury.scarlet.execution

import java.math.{BigDecimal, BigInteger}
import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.SpillStore
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Decimal38, EngineConfig}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Decimal sums past 18 digits against DuckDB. `big` holds values close to `10^18` whose sums pass
 * 64 bits, `swing` passes `2^63` in the middle of the table and comes back, and `small` never
 * needs a second long. Both engines make the same table from the row number.
 */
class TestWideDecimals extends AnyFlatSpec with Matchers:

  private def bigAt(row: Int): Long =
    if row % 5 == 3 then -(899999999999999999L - row * 2L) else 900000000000000000L - row

  private def swingAt(row: Int, rows: Int): Long =
    if row < rows / 2 then 899999999999999999L else -899999999999999998L

  private def table(rows: Int): Dataset[Row] =
    val order = Array.range(0, rows)
    Dataset.fromColumns(
      Vector(
        Column.int32("id", order),
        Column.int32("g", order.map(_ % 7)),
        Column.int32("h", order.map(_ % 5003)),
        Column.nullableUtf8("s", order.map(row => s"s${row % 11}"), order.map(_ % 23 != 0)),
        Column.nullableDecimal(
          "small",
          15,
          2,
          order.map(row => (row % 1000).toLong - 500L),
          order.map(_ % 13 != 0),
        ),
        Column.nullableDecimal("big", 18, 2, order.map(bigAt), order.map(_ % 17 != 0)),
        Column.decimal("swing", 18, 0, order.map(swingAt(_, rows))),
        Column.int64("k", order.map(_ * 3L)),
        Column.float64("d", order.map(_ * 0.5)),
      ),
    )

  private def duckTable(connection: Connection, rows: Int): Unit =
    val cents = "0.01::decimal(3,2)"
    val sql =
      s"""create table t as select i::integer as id, (i % 7)::integer as g,
         |(i % 5003)::integer as h, case when i % 23 <> 0 then 's' || (i % 11) end as s,
         |case when i % 13 <> 0 then ((i % 1000 - 500)::decimal(13,0) * $cents)::decimal(15,2) end
         |  as small,
         |case when i % 17 <> 0 then ((case when i % 5 = 3 then -(899999999999999999 - i * 2)
         |  else 900000000000000000 - i end)::decimal(18,0) * $cents)::decimal(18,2) end as big,
         |(case when i < ${rows / 2} then 899999999999999999 else -899999999999999998 end)
         |  ::decimal(18,0) as swing,
         |(i * 3)::bigint as k, (i * 0.5)::double as d
         |from range($rows) r(i)""".stripMargin
    val statement = connection.createStatement()
    try
      val _ = statement.execute(sql)
    finally statement.close()

  private def withDuck[A](rows: Int)(body: (String => Vector[Vector[Any]]) => A): A =
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      duckTable(connection, rows)
      body(ask(connection, _))
    finally connection.close()

  private def ask(connection: Connection, sql: String): Vector[Vector[Any]] =
    val statement = connection.createStatement()
    try
      val results = statement.executeQuery(sql)
      val width = results.getMetaData.getColumnCount
      Iterator
        .continually(results.next())
        .takeWhile(identity)
        .map(_ =>
          Vector.tabulate(width) { at =>
            results.getObject(at + 1) match
              case null => None
              case value: BigDecimal => value
              case value: BigInteger => new BigDecimal(value)
              case value: java.lang.Integer => BigDecimal.valueOf(value.toLong)
              case value: java.lang.Long => BigDecimal.valueOf(value)
              case other => other
          },
        )
        .toVector
    finally statement.close()

  private def plain(cell: Cell): Any = cell match
    case Cell.Null => None
    case Cell.Int32(value) => BigDecimal.valueOf(value.toLong)
    case Cell.Int64(value) => BigDecimal.valueOf(value)
    case Cell.Float64(value) => java.lang.Double.valueOf(value)
    case Cell.Utf8(value) => value
    case Cell.Bool(value) => java.lang.Boolean.valueOf(value)
    case other => Decimal38.decimalOf(other).getOrElse(fail(s"unexpected $other"))

  private def same(left: Any, right: Any): Boolean = (left, right) match
    case (a: BigDecimal, b: BigDecimal) => a.compareTo(b) == 0
    case (a: java.lang.Double, b: java.lang.Double) =>
      a == b || math.abs(a - b) <= 1e-13 * math.max(math.abs(a), math.abs(b))
    case (a, b) => a == b

  private def compare(sql: String, ours: Vector[Vector[Any]], theirs: Vector[Vector[Any]]): Unit =
    withClue(s"$sql: ") {
      ours.size shouldBe theirs.size
      ours.zip(theirs).zipWithIndex.foreach { case ((a, b), row) =>
        if !(a.size == b.size && a.zip(b).forall(same)) then fail(s"row $row is $a, not $b")
      }
    }

  private def run(sql: String, rows: Dataset[Row]): Vector[Vector[Any]] =
    Sql.run(sql, Map("t" -> rows)) match
      case QueryResult.Rows(found) => found.collect().toVector.map(_.cells.map(plain))
      case QueryResult.Value(value, _) => Vector(Vector(value.fold[Any](None)(BigDecimal.valueOf)))

  private def withConfig[A](config: EngineConfig => EngineConfig)(body: => A): A =
    val before = EngineConfig.get
    EngineConfig.set(config(before))
    try body
    finally EngineConfig.set(before)

  private val aggregates = Vector(
    "select sum(big), sum(small), sum(swing), count(big), count(*) from t",
    "select avg(big), avg(small), avg(swing), min(big), max(big) from t",
    "select sum(big + big), sum(big - small), sum(big * 2), sum(-big), sum(abs(big)) from t",
    "select sum(case when g = 1 then big else 0 end), sum(coalesce(big, 0)) from t",
    "select g, sum(big), sum(small), avg(big), count(*) from t group by g order by g",
    "select g, sum(swing), min(swing), max(big), sum(k) from t group by g order by g",
    "select h, sum(big), avg(small), max(big) from t group by h order by h",
    "select id, sum(big), sum(swing) from t group by id order by id limit 50",
    "select s, sum(big), avg(swing), count(big) from t group by s order by s nulls last",
    "select s, g, sum(big), sum(small) from t group by s, g order by s nulls last, g",
    "select g, h, sum(big) from t group by g, h order by g, h limit 100",
    "select g, sum(big) from t where id % 3 = 1 group by g order by g",
    "select small, sum(big) from t group by small order by small nulls last",
    "select sum(distinct small), sum(big) from t",
    "select g, s, sum(big) from t group by grouping sets ((g), (s), ()) " +
      "order by g nulls last, s nulls last",
  )

  private val groups = "(select h, g, sum(big) as v, sum(small) as w from t group by h, g) x"

  private val shapes = Vector(
    // Arithmetic over a sum.
    "select g, sum(big) + 1, sum(big) - sum(small), sum(big) * 2, -sum(big) from t " +
      "group by g order by g",
    "select g, sum(big) + sum(big), sum(big) * 1.5, sum(small) * sum(small), abs(sum(big)) " +
      "from t group by g order by g",
    "select round(sum(big), 1), floor(sum(big)), ceil(sum(big)), sign(sum(big)) from t",
    "select sum(big) + 0.5e0, cast(sum(big) as double), sum(swing) * 0.25 from t",
    // Comparison, HAVING, ORDER BY and top rows.
    "select h, sum(big) as v from t group by h having sum(big) > 0 order by h",
    "select h, sum(big) as v from t group by h having sum(big) between 0 and 1e18 order by h",
    "select h, sum(big) from t group by h having sum(big) > sum(small) order by h",
    "select h, sum(big) as v from t group by h order by v desc nulls last, h",
    "select h, sum(big) as v from t group by h order by v nulls first, h limit 20",
    "select sum(big) > 5, sum(big) = sum(big), sum(big) < sum(swing), sum(big) <> k from t " +
      "group by k order by k limit 10",
    // Casts and texts.
    "select cast(sum(big) as varchar), cast(sum(small) as varchar) from t",
    "select cast(sum(small) as decimal(18,2)), cast(sum(small) as decimal(10,1)), " +
      "cast(sum(small) as bigint) from t where id % 1000 = 500",
    "select try_cast(sum(big) as decimal(18,2)), try_cast(sum(big) as bigint) from t",
    // Conditions.
    "select g, coalesce(sum(big), 0), case when g > 2 then sum(big) else sum(small) end from t " +
      "group by g order by g",
    "select g, greatest(sum(big), sum(small)), least(sum(big), 1), nullif(sum(big), 0) from t " +
      "group by g order by g",
    // A sum as a group key, a distinct value, and an input of another aggregate.
    s"select v, count(*) from $groups group by v order by v nulls last",
    s"select v, g, count(*), max(w) from $groups group by v, g order by v nulls last, g",
    s"select distinct v from $groups order by v nulls last",
    s"select count(distinct v), sum(v), min(v), max(v), avg(v), count(v) from $groups",
    s"select g, count(distinct v), sum(v), min(v), max(v) from $groups group by g order by g",
    s"select g, sum(v + w), sum(v) - sum(w) from $groups group by g order by g",
    // Joins on a sum and past one.
    s"select x.h, b.h, x.v from $groups join (select h, g, sum(big) as v from t group by h, g) b " +
      "on x.v = b.v order by x.v, x.h, b.h limit 500",
    "select a.id, b.v from t a join (select g, sum(big) as v from t group by g) b on a.g = b.g " +
      "order by a.id limit 200",
    "select a.id, b.v from t a left join (select h, sum(big) as v from t where h > 9 group by h) " +
      "b on a.id = b.h order by a.id limit 200",
    // Set operations and subqueries.
    "select sum(big) as v from t union all select sum(small) from t order by v nulls last",
    "select sum(big) as v from t union select small from t order by v nulls last limit 30",
    "select h, sum(big) as v from t group by h except select h, sum(big) from t where g > 1 " +
      "group by h order by h, v limit 100",
    "select h, sum(big) as v from t group by h intersect select h, sum(big) from t group by h " +
      "order by h, v limit 100",
    "select h, sum(big) as v from t group by h having sum(big) = " +
      "(select max(v) from (select sum(big) as v from t group by h) y) order by h",
    "select id from t where big < (select sum(big) from t) order by id limit 20",
    // Windows.
    "select id, sum(big) over (partition by g order by id) as v from t order by id limit 300",
    "select id, sum(swing) over (order by id), avg(big) over (partition by h) from t " +
      "order by id limit 300",
    "select h, v, rank() over (order by v desc nulls last, h), lag(v) over (order by h), " +
      "lead(v, 2, 0) over (order by h), sum(v) over (order by h) " +
      "from (select h, sum(big) as v from t group by h) y order by h limit 300",
    "select h, min(v) over (partition by h % 10), max(v) over (order by h), " +
      "avg(v) over (partition by h % 3), first_value(v) over (partition by h % 7 order by h) " +
      "from (select h, sum(big) as v from t group by h) y order by h limit 300",
  )

  private val all = aggregates ++ shapes

  private def check(rows: Int, queries: Vector[String], configs: (EngineConfig => EngineConfig)*)
      : Unit =
    val input = table(rows)
    withDuck(rows) { duck =>
      queries.foreach { sql =>
        val wanted = duck(sql)
        configs.foreach(config => withConfig(config)(compare(sql, run(sql, input), wanted)))
      }
    }

  Vector(0, 1, 2, 37, 1025, 8193).foreach { rows =>
    s"every shape over $rows rows" should "match DuckDB on both paths" in {
      check(
        rows,
        all,
        _.copy(threadPoolSize = 4),
        _.copy(threadPoolSize = 4, optimize = false),
      )
    }
  }

  "the row path" should "match DuckDB" in {
    Vector(0, 1, 1025).foreach(rows => check(rows, all, _.copy(columnarExecution = false)))
  }

  "a table past one chunk" should "match DuckDB with one thread and with eight" in {
    check(140000, all, _.copy(threadPoolSize = 1), _.copy(threadPoolSize = 8))
  }

  it should "match DuckDB when it spills" in {
    val spills = Files.createTempDirectory("scarlet-wide-decimals")
    try
      check(
        140000,
        all,
        _.copy(
          threadPoolSize = 4,
          spillEnabled = true,
          spillBudgetBytes = 64L << 10,
          spillDirectory = spills.toString,
        ),
      )
      SpillStore.listForTest(spills) shouldBe empty
    finally
      val _ = Files.deleteIfExists(spills)
  }

  private def refused(sql: String, input: Dataset[Row]): String =
    val texts = Vector(true, false).map { columnar =>
      withConfig(_.copy(columnarExecution = columnar)) {
        the[IllegalArgumentException].thrownBy(run(sql, input)).getMessage
      }
    }
    texts.distinct.size shouldBe 1
    texts.mkString.take(80)

  "a result past 38 digits" should "be refused as DuckDB refuses it" in {
    val rows = 2000
    val input = table(rows)
    withDuck(rows) { duck =>
      Vector(
        "select sum(big) * sum(big) from t",
        "select sum(v * v) from (select sum(big) as v from t group by g) x",
        "select sum(v) from (select sum(big) * 10000000000000000 as v from t group by id) x",
      ).foreach { sql =>
        withClue(sql) {
          val _ = the[java.sql.SQLException] thrownBy duck(sql)
          refused(sql, input) should include("does not fit precision 38")
        }
      }
    }
  }

  "a cast that does not fit" should "be refused" in {
    val input = table(2000)
    refused("select cast(sum(big) as decimal(18,2)) from t", input) should include("does not fit")
    refused("select cast(sum(big) as bigint) from t", input) should include("does not fit")
  }

  "a sum" should "keep its kind in rows and batches" in {
    val rows = table(100)
    Sql.run("select sum(big) as v, sum(small) as w from t", Map("t" -> rows)) match
      case QueryResult.Rows(found) =>
        val cells = found.collect().toVector.flatMap(_.cells)
        val total = (0 until 100).filter(_ % 17 != 0).map(bigAt).map(BigInteger.valueOf)
          .foldLeft(BigInteger.ZERO)(_.add(_))
        cells.headOption shouldBe Some(Cell.WideDecimal(38, 2, total))
        cells.lift(1).map(_.getClass.getSimpleName) shouldBe Some("Decimal")
      case other => fail(s"not rows: $other")
  }
