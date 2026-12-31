package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.columnar.internal.SpillStore
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Joins on text and on several columns give the rows that DuckDB gives, from the same Parquet
 * files. The two sides share their column names. Their texts are in other dictionaries, in another
 * order, and some are null or empty.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
final class TestTextJoins extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val original = EngineConfig.get
  private var dir: Path = null
  private var spills: Path = null
  private var connection: Connection = null

  private val sizes = Vector(0, 1, 1025, 8193, 140000)

  private val fields = Vector(
    ColumnField("id", ColumnKind.Int64),
    ColumnField("k", ColumnKind.Int32),
    ColumnField("t", ColumnKind.Utf8),
    ColumnField("u", ColumnKind.Utf8),
    ColumnField("d", ColumnKind.Date),
    ColumnField("n", ColumnKind.Decimal(12, 2)),
  )

  /** `t` has about a third as many values as rows, `u` has a few. */
  private def six(value: Double): String =
    java.math.BigDecimal.valueOf(value).setScale(6, java.math.RoundingMode.HALF_UP).toPlainString

  private def made(rows: Int, shift: Int): String =
    s"""select i::bigint as id,
       |  (case when i % 17 = 3 then null else (i * 3 + $shift) % 50 end)::int as k,
       |  case when i % 11 = 5 then null when i % 101 = 7 then ''
       |    else 'wört ' || ((i * 7 + $shift) % (${rows / 3} + 1)) end as t,
       |  case when i % 7 = 4 then null else 'c' || ((i + $shift) % 5) end as u,
       |  date '2001-01-01' + ((i + $shift) % 9)::int as d,
       |  (((i * 5 + $shift) % 90) / 2.0)::decimal(12, 2) as n
       |from range($rows) r(i)""".stripMargin

  override def beforeAll(): Unit =
    super.beforeAll()
    ExecutionModuleSupport.initialize()
    dir = Files.createTempDirectory("text-joins")
    spills = Files.createTempDirectory("text-joins-spill")
    connection = DriverManager.getConnection("jdbc:duckdb:")
    val statement = connection.createStatement()
    for
      rows <- sizes
      (side, shift) <- Vector("l" -> 0, "r" -> 2)
    do
      val name = s"$side$rows"
      val path = dir.resolve(s"$name.parquet")
      val _ = statement.execute(
        s"COPY (${made(rows, shift)}) TO '$path' (FORMAT PARQUET, ROW_GROUP_SIZE 20000)",
      )
      statement.execute(s"CREATE VIEW $name AS SELECT * FROM read_parquet('$path')")

  override def afterAll(): Unit =
    EngineConfig.set(original)
    connection.close()
    sizes.foreach { rows =>
      Vector("l", "r").foreach(side => Files.deleteIfExists(dir.resolve(s"$side$rows.parquet")))
    }
    Files.deleteIfExists(dir)
    Files.deleteIfExists(spills)
    super.afterAll()

  private lazy val tables: Map[String, Dataset[Row]] =
    (for
      rows <- sizes
      side <- Vector("l", "r")
    yield
      val name = s"$side$rows"
      name -> Dataset.fromSource(ParquetReader.source(dir.resolve(s"$name.parquet"), fields))
    ).toMap

  private def duck(sql: String): Vector[String] =
    val rows = connection.createStatement().executeQuery(sql)
    val width = rows.getMetaData.getColumnCount
    Iterator
      .continually(rows)
      .takeWhile(_.next())
      .map(r => (1 to width).map(i => shown(r.getObject(i))).mkString("|"))
      .toVector
      .sorted

  private def shown(value: AnyRef): String = value match
    case null => "null"
    case number: java.lang.Double => six(number.doubleValue)
    case other => String.valueOf(other)

  private def text(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(v) => s"$v"
    case Cell.Int64(v) => s"$v"
    case Cell.Float64(v) => six(v)
    case Cell.Utf8(v) => v
    case Cell.Date(days) => java.time.LocalDate.ofEpochDay(days.toLong).toString
    case Cell.Bool(v) => s"$v"
    case Cell.Decimal(_, scale, v) => java.math.BigDecimal.valueOf(v, scale).toPlainString
    case other => fail(s"unexpected $other")

  private def answer(sql: String, conf: EngineConfig): Vector[String] =
    EngineConfig.set(conf)
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) =>
        rows.collect().map(_.cells.map(text).mkString("|")).toVector.sorted
      case other => fail(s"unexpected $other")

  private def spilling(budget: Long): EngineConfig = original.copy(
    threadPoolSize = 4,
    spillEnabled = true,
    spillBudgetBytes = budget,
    spillDirectory = spills.toString,
  )

  /** The full rewrite, row-path, hash and spill matrix on the equal small pair. Other small pairs
   * run the default columns path; the 140,000-row cases always keep both columns and spill. */
  private val fullPair = (1025, 1025)

  private def ways(left: Int, right: Int): Vector[(String, EngineConfig)] =
    val rows = left max right
    val columns = "columns" -> original.copy(threadPoolSize = 4)
    if rows > 100000 then Vector(columns, "spill" -> spilling(1L << 20))
    else if (left, right) != fullPair then Vector(columns)
    else
      Vector(
        columns,
        "spill" -> spilling(0L),
        "spill some" -> spilling(64L << 10),
        "no rewrites" -> original.copy(optimize = false),
        "rows" -> original.copy(columnarExecution = false),
        "hash" -> original.copy(broadcastJoinThreshold = 0L, broadcastBuildBudgetBytes = 0L),
      )

  private val pairs = Vector(
    (0, 1025),
    (1025, 0),
    (0, 0),
    (1, 1),
    (1, 1025),
    (1025, 1025),
    (8193, 1025),
    (1025, 8193),
    (140000, 8193),
    (8193, 140000),
    (140000, 140000),
  )

  /** Boundary and multi-batch shapes. The 140,000-row cases stay in `pairs`. */
  private lazy val small = Vector(
    (0, 1025),
    (1025, 0),
    (1, 1025),
    (1025, 1025),
    (8193, 1025),
    (1025, 8193),
  )

  /** `sql` names its tables L and R. */
  private def same(
      sql: String,
      over: Vector[(Int, Int)] = small,
      rowPath: Boolean = true,
  ): Unit =
    over.foreach { (left, right) =>
      val query = sql.replaceAll("\\bL\\b", s"l$left").replaceAll("\\bR\\b", s"r$right")
      val wanted = duck(query)
      val used = ways(left, right).filter((way, _) => rowPath || !way.startsWith("rows"))
      used.foreach { (way, conf) =>
        withClue(s"$way: $query: ") {
          val got =
            try answer(query, conf)
            catch case failed: IllegalArgumentException => fail(failed.getMessage, failed)
          got.size shouldBe wanted.size
          got.zip(wanted).find(_ != _) shouldBe None
        }
      }
      SpillStore.listForTest(spills) shouldBe empty
    }

  private val joins = Vector("join", "left join", "right join", "full join")

  "a join on a text" should "match equal texts of two dictionaries" in {
    joins.foreach { join =>
      same(s"select a.id, b.id as other, a.t, b.t as s, b.u from L a $join R b on a.t = b.t")
    }
  }

  it should "read only what the query asks for" in {
    same("select a.id, b.u from L a join R b on a.t = b.t")
    same("select b.id, a.u from L a left join R b on a.t = b.t")
    same("select count(*) as n, sum(a.id) as s, max(b.id) as m from L a join R b on a.t = b.t")
    same("select b.u, count(*) as n, sum(a.id) as s from L a join R b on a.t = b.t group by b.u")
    same("select a.t, count(*) as n, min(b.d) as s from L a join R b on a.t = b.t group by a.t", pairs)
  }

  it should "match a few long repeated texts" in {
    same(
      "select a.id, b.id as other from L a join R b on a.u = b.u",
      Vector((1, 1025), (1025, 1025)),
    )
    same("select a.id, b.id as other from L a full join R b on a.u = b.u", Vector((1025, 1)))
  }

  it should "give every column of both sides" in {
    joins.drop(1).foreach { join =>
      same(s"select * from L a $join R b on a.t = b.t")
    }
  }

  "a join on several keys" should "match a text and an int" in {
    joins.foreach { join =>
      same(s"select a.id, b.id as other, b.t from L a $join R b on a.t = b.t and a.k = b.k", pairs.drop(8))
    }
  }

  it should "match two texts" in {
    joins.foreach { join =>
      same(s"select a.id, b.id as other, a.u from L a $join R b on a.u = b.u and b.t = a.t")
    }
  }

  it should "match two numbers, and three keys, and four" in {
    joins.foreach { join =>
      same(
        s"select a.id, b.id as other from L a $join R b on a.id = b.id and a.k = b.k",
        pairs.filterNot(_ == (8193, 140000)),
      )
      same(
        s"select a.id, b.id as other, b.k from L a $join R b on a.k = b.k and a.d = b.d and a.t = b.t",
      )
      same(
        s"select a.id, b.id as other from L a $join R b on a.u = b.u and a.k = b.k and a.d = b.d and a.id = b.id",
      )
    }
  }

  it should "take an int and a long as keys together" in {
    joins.foreach { join =>
      same(s"select a.id, b.id as other from L a $join R b on a.k = b.id and a.u = b.u")
    }
  }

  "a join on one number" should "match an int with a long and with a decimal" in {
    joins.foreach { join =>
      same(s"select a.id, b.id as other, a.k from L a $join R b on a.k = b.id")
      same(s"select a.k, b.n from L a $join R b on a.k = b.n", small.filter(_._2 <= 1025))
      same(s"select a.id, b.n from L a $join R b on a.id = b.n")
    }
    same("select * from L a join R b on a.k = b.n", small.filter(_._2 <= 1025))
    same("select b.n * 2 as x, b.u from L a join R b on a.id = b.n where b.n > 3")
    same("select b.n, count(*) as c from L a join R b on a.id = b.n group by b.n")
    same("select id from L where k in (select id from R)")
    same("select id from L where k in (select n from R)")
  }

  "tables without aliases" should "keep their columns of the same name apart" in {
    same("select L.k, R.k from L join R on L.id = R.id")
    same("select R.u, count(*) as c, sum(L.k) as s from L join R on L.id = R.id group by R.u")
    same("select L.id, R.k as other from L left join R on L.id = R.id where R.k is null")
    same("select L.id, R.k as other from L join R on L.id = R.id where R.k > 10 and L.k < 30")
  }

  "a join on several keys" should "filter one side, or both together" in {
    same("select a.id, b.id as other from L a join R b on a.t = b.t and a.k = b.k and a.id > b.id")
    same("select a.id, b.id as other from L a join R b on a.t = b.t and a.u = 'c1' and b.k > 7")
    same(
      "select a.id, b.id as other from L a left join R b on a.t = b.t and a.k = b.k and b.u = 'c1'",
    )
    same(
      "select a.id, b.id as other from L a right join R b on a.t = b.t and a.k = b.k and a.u = 'c1'",
    )
  }

  it should "find the keys of a comma join" in {
    same("select a.id, b.id as other from L a, R b where a.t = b.t and a.u = b.u and a.k = b.k")
  }

  "a chain of joins" should "keep the columns of an outer join" in {
    same(
      "select a.id, b.id as x, c.id as y from L a left join R b on a.t = b.t and a.k = b.k join R c on a.id = c.id",
    )
    same(
      "select a.id, b.id as x, c.id as y from L a full join R b on a.t = b.t and a.k = b.k left join R c on b.id = c.id",
      // The row path does not know the kind of a column that is null in every row.
      rowPath = false,
    )
    // The WHERE clause sees the rows that the right join added.
    same(
      "select a.id, b.id as x, c.id as y from L a join R b on a.id = b.id right join R c on a.t = c.t and a.k = c.k where a.k > 3",
    )
    same(
      "select a.id, c.id as y from L a join R b on a.id = b.id full join R c on a.t = c.t and a.k = c.k where a.id is null",
    )
  }

  "a subquery" should "test a text" in {
    same("select id, t from L where t in (select t from R where k < 20)")
    same("select id, t from L where t in (select t from R)")
    same("select id, t from L where t not in (select t from R where t is not null and k < 20)")
    same("select id, t from L where t not in (select t from R where k < 20)")
    same("select id from L a where exists (select 1 from R b where b.t = a.t and b.k > 30)")
    same("select id from L a where not exists (select 1 from R b where b.t = a.t and b.k > 30)")
  }

  it should "read its own table when two tables have the same columns" in {
    Vector("avg", "sum", "min", "max").foreach { call =>
      same(s"select id from L a where a.id > (select $call(b.id) from R b where b.k = a.k)")
      same(s"select id from L a where a.id > (select $call(b.id) from L b where b.k = a.k)")
    }
  }

  it should "be computed for each text" in {
    same("select id from L a where a.id > (select avg(b.id) from R b where b.t = a.t)")
    same("select id from L a where a.id <= (select max(b.id) from R b where b.t = a.t)")
  }

  "a join on a text" should "count its table in the memory pool" in {
    EngineConfig.set(original.copy(threadPoolSize = 4))
    val sql = "select a.id, b.id as other from l1025 a join r140000 b on a.t = b.t"
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) =>
        val _ = the[MemoryLimitExceededException] thrownBy {
          rows.collect(QueryOptions(memoryLimitBytes = Some(1L << 20)))
        }
        rows.collect(QueryOptions(memoryLimitBytes = Some(1L << 28))).size should be > 0
      case other => fail(s"unexpected $other")
  }
