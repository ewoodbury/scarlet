package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, SpillBudget, WideColumns, WideInput}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql, SqlParam}

/**
 * A join count with a second condition, on a pool small enough that the sides go to files. 1606
 * part 5. The count matches DuckDB, including nulls, an empty join, and more than one batch.
 */
class TestJoinSpill1606 extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val original = EngineConfig.get
  private val dir = Files.createTempDirectory("scarlet-1606-spill")
  private val spills = Files.createTempDirectory("scarlet-1606-files")
  private val tiny =
    original.copy(
      threadPoolSize = 4,
      spillEnabled = true,
      columnarExecution = true,
      spillDirectory = spills.toString,
      spillBudgetBytes = 64L << 10,
    )
  private val held = tiny.copy(spillEnabled = false)

  private val sql = "select count(*) as n from l join r on l_k = r_k where l_long < r_long"

  override def beforeAll(): Unit =
    super.beforeAll()
    ExecutionModuleSupport.initialize()

  override def afterAll(): Unit =
    EngineConfig.set(original)
    wipe(dir)
    wipe(spills)
    super.afterAll()

  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private def wipe(root: Path): Unit =
    if Files.exists(root) then
      val walked = Files.walk(root)
      try
        val paths = scala.collection.mutable.ArrayBuffer.empty[Path]
        walked.forEach(path => { val _ = paths.addOne(path) })
        paths.reverse.foreach(path => { val _ = Files.deleteIfExists(path) })
      finally walked.close()

  private def padded(
      key: String,
      value: String,
      pad: String,
      rows: Int,
      extra: Int,
  ): Vector[WideInput] =
    columns(key, value, rows) ++ Vector.tabulate(extra) { at =>
      WideInput.nullableLongs(
        s"$pad$at",
        Array.tabulate(rows)(_.toLong),
        Array.tabulate(rows)(_ => true),
      )
    }

  private def columns(key: String, value: String, rows: Int): Vector[WideInput] =
    Vector(
      WideInput.nullableLongs(
        key,
        Array.tabulate(rows)(_.toLong),
        Array.tabulate(rows)(i => i % 17 != 0),
      ),
      WideInput.nullableLongs(
        value,
        Array.tabulate(rows)(i => if i % 2 == 0 then i.toLong - 1L else i.toLong + 5L),
        Array.tabulate(rows)(i => i % 19 != 0),
      ),
    )

  private def written(name: String, cols: Vector[WideInput], groupRows: Int): Dataset[Row] =
    val path = dir.resolve(s"$name.parquet")
    ParquetWriter.write(DatasetPlans.ofColumns(cols, 1), path, rowGroupRows = groupRows)
    Dataset.fromSource(ParquetReader.source(path, WideColumns(cols).fields))

  private def counted(input: Map[String, Dataset[Row]], conf: EngineConfig): Long =
    EngineConfig.set(conf)
    Sql.run(sql, input, Seq.empty[SqlParam], QueryOptions()) match
      case QueryResult.Value(Some(n), _) => n
      case other => fail(s"not a count: $other")

  "a residual count" should "spill a small pool and agree with DuckDB, nulls included" in {
    val rows = 8000
    val input = Map(
      "l" -> written("l", columns("l_k", "l_long", rows), 2000),
      "r" -> written("r", columns("r_k", "r_long", rows), 2000),
    )
    val duck = DuckConformance.query(sql, input) match
      case List(Vector(Cell.Int64(n))) => n
      case other => fail(s"duck: $other")
    counted(input, held) shouldBe duck
    PairJoin.resetRunsForTest()
    counted(input, tiny) shouldBe duck
    PairJoin.runsForTest._1 should be > 0
  }

  "an empty residual count" should "be zero when the pool is small" in {
    val input = Map(
      "l" -> written("empty-l", columns("l_k", "l_long", 0), 16),
      "r" -> written("empty-r", columns("r_k", "r_long", 0), 16),
    )
    counted(input, tiny) shouldBe 0L
    DuckConformance.query(sql, input) shouldBe List(Vector(Cell.Int64(0L)))
  }

  "a residual count" should "spill more than one batch over 131072 rows and agree with DuckDB" in {
    val rows = 131073
    val group = 65536
    val input = Map(
      "l" -> written("big-l", columns("l_k", "l_long", rows), group),
      "r" -> written("big-r", columns("r_k", "r_long", rows), group),
    )
    val duck = parquetCount(dir.resolve("big-l.parquet"), dir.resolve("big-r.parquet"))
    counted(input, held) shouldBe duck
    PairJoin.resetRunsForTest()
    counted(input, tiny) shouldBe duck
    PairJoin.runsForTest._1 should be > 0
  }

  "a residual count" should "drop an unread wide column when the spill cap cannot hold it" in {
    val rows = 2000
    val extra = 200
    val input = Map(
      "l" -> written("wide-l", padded("l_k", "l_long", "l_pad", rows, extra), 1000),
      "r" -> written("wide-r", padded("r_k", "r_long", "r_pad", rows, extra), 1000),
    )
    val duck = parquetCount(dir.resolve("wide-l.parquet"), dir.resolve("wide-r.parquet"))
    val cap = 1L << 20
    val tight = tiny.copy(spillMaxBytes = cap, spillBudget = Some(new SpillBudget(cap)))
    PairJoin.resetRunsForTest()
    counted(input, tight) shouldBe duck
    PairJoin.runsForTest._1 should be > 0
  }

  /** DuckDB reads the parquet files themselves, so 131073 rows are not inserted one by one. */
  private def parquetCount(left: Path, right: Path): Long =
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val query =
          "select count(*) from read_parquet('" + left + "') l join read_parquet('" + right +
            "') r on l.l_k = r.r_k where l.l_long < r.r_long"
        val results = statement.executeQuery(query)
        try
          if results.next() then results.getLong(1)
          else fail("duck returned no count")
        finally results.close()
      finally statement.close()
    finally connection.close()
