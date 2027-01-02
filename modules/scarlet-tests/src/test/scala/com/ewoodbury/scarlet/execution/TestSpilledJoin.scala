package com.ewoodbury.scarlet.execution

import java.nio.file.Files

import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Plan, WideColumns, WideInput}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.sql.{QueryResult, Sql, SqlParam}

/** A join whose sides do not fit the spill budget gives the same rows through files. */
class TestSpilledJoin extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val original = EngineConfig.get
  private lazy val dir = Files.createTempDirectory("scarlet-join-spill")
  private lazy val spills = Files.createTempDirectory("scarlet-join-spill-files")
  private lazy val base =
    original.copy(
      threadPoolSize = 4,
      spillEnabled = false,
      columnarExecution = true,
      spillDirectory = spills.toString,
    )

  private val rows = 90000
  private val keys = 40000

  private def table(name: String, columns: Vector[WideInput], groupRows: Int) =
    val path = dir.resolve(s"$name.parquet")
    ParquetWriter.write(DatasetPlans.ofColumns(columns, 1), path, rowGroupRows = groupRows)
    name -> (path, WideColumns(columns).fields)

  /** Many rows; some keys that `r` lacks, some null. */
  private def left = Vector(
    WideInput.nullableInts(
      "l_k",
      Array.tabulate(rows)(i => (i * 7919L % 50000L).toInt),
      Array.tabulate(rows)(_ % 13 != 0),
    ),
    WideInput.longs("l_id", Array.tabulate(rows)(_.toLong)),
    WideInput.nullableLongs(
      "l_long",
      Array.tabulate(rows)(i => i * 31L % 45000L - 2000L),
      Array.tabulate(rows)(_ % 17 != 0),
    ),
    WideInput.decimals("l_dec", 15, 2, Array.tabulate(rows)(i => i * 700L % 5000000L)),
    WideInput.dates("l_day", Array.tabulate(rows)(i => i % 9000)),
    // Nine of ten rows have one key.
    WideInput.ints("l_hot", Array.tabulate(rows)(i => if i % 10 != 0 then 7 else i % 5000)),
    WideInput.nullableStrings(
      "l_word",
      Array.tabulate(rows)(i => s"wört ${i % 3001}"),
      Array.tabulate(rows)(_ % 19 != 0),
    ),
    WideInput.doubles("l_real", Array.tabulate(rows)(i => i * 0.25)),
  )

  private def right(side: String) = Vector(
    WideInput.nullableInts(
      s"${side}_k",
      Array.tabulate(keys)(i => i),
      Array.tabulate(keys)(_ % 23 != 0),
    ),
    WideInput.longs(s"${side}_long", Array.tabulate(keys)(_.toLong)),
    WideInput.decimals(s"${side}_dec", 15, 4, Array.tabulate(keys)(i => i * 10000L)),
    WideInput.dates(s"${side}_day", Array.tabulate(keys)(i => i / 8)),
    // Three rows for each key.
    WideInput.ints(s"${side}_three", Array.tabulate(keys)(_ / 3)),
    WideInput.ints(s"${side}_hot", Array.tabulate(keys)(i => if i % 10 != 0 then 7 else i)),
    WideInput.nullableStrings(
      s"${side}_name",
      Array.tabulate(keys)(i => s"name of $i"),
      Array.tabulate(keys)(_ % 29 != 0),
    ),
    WideInput.longs(s"${side}_size", Array.tabulate(keys)(i => i * 3L)),
  )

  // A few rows, two of them with the key that most rows of `r` have.
  private def few = Vector(
    WideInput.ints("f_k", Array(7, 7, 20, 30, 39990, -1)),
    WideInput.strings("f_name", Array("a", "b", "c", "d", "e", "f")),
  )

  private lazy val paths = Map(
    table("l", left, 20000),
    table("r", right("r"), 9000),
    table("s", right("s"), 11000),
    table("f", few, 100),
  )

  override def beforeAll(): Unit =
    super.beforeAll()
    ExecutionModuleSupport.initialize()

  override def afterAll(): Unit =
    EngineConfig.set(original)
    paths.values.foreach((path, _) => Files.deleteIfExists(path))
    Files.deleteIfExists(dir)
    Files.deleteIfExists(spills)
    super.afterAll()

  private def tables: Map[String, Dataset[Row]] = paths.map { case (name, (path, fields)) =>
    name -> Dataset.fromSource(ParquetReader.source(path, fields))
  }

  private def dataset(sql: String): Dataset[Row] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(found) => found
      case other => fail(s"not rows: $other")

  private def answer(sql: String, conf: EngineConfig): Map[Vector[Cell], Int] =
    EngineConfig.set(conf)
    dataset(sql).collect().toVector.map(_.cells).groupBy(identity).view.mapValues(_.size).toMap

  private def spilling(budget: Long): EngineConfig =
    base.copy(spillEnabled = true, spillBudgetBytes = budget)

  /** Checks `sql` at each budget, and that the join went through files at the first one. */
  private def same(sql: String, budgets: Long*): Unit =
    val wanted = answer(sql, base)
    withClue(s"$sql: ")(wanted.size should be > 0)
    budgets.zipWithIndex.foreach { (budget, at) =>
      PairJoin.resetRunsForTest()
      withClue(s"$sql with $budget bytes: ") {
        val got = answer(sql, spilling(budget))
        got.size shouldBe wanted.size
        got shouldBe wanted
        if at == 0 then PairJoin.runsForTest._1 should be > 0
      }
      SpillStore.listForTest(spills) shouldBe empty
    }

  private val Tiny = 64L << 10
  private val Small = 1L << 20

  "an inner join" should "give the rows of the join in memory" in {
    same("select l_id, l_word, r_name from l join r on l_k = r_k", Small, Tiny, 0L)
    same("select l_id, r_size from l join r on l_long = r_long", Small, Tiny)
    same("select l_id, r_size, l_dec from l join r on l_dec = r_dec", Small, Tiny)
    same("select l_id, r_size, r_day from l join r on l_day = r_day", Small, Tiny)
  }

  it should "give every pair of a repeated key" in {
    same("select l_id, r_name from l join r on l_k = r_three", Small, Tiny)
  }

  it should "join on a second pair of keys" in {
    val sql = "select l_id, r_name from l join r on l_day = r_day where l_long = r_long"
    same(sql, Small, Tiny)
  }

  it should "end when most rows of a side have one key" in {
    same("select l_id, r_name from l join r on l_hot = r_k", Small, Tiny)
    // `r` is the smaller side and is hashed. Most of its rows have one key.
    same("select l_id, r_long from l join r on l_k = r_hot", Tiny)
    val (_, again, parts) = PairJoin.runsForTest
    again should be > 0
    parts should be > 0
    // A left join hashes its right side, which has the hot key here.
    def rows = tables("f").leftJoinColumns(tables("r"), 0, 5).collect().toVector.map(_.cells)
    EngineConfig.set(base)
    val wanted = rows
    EngineConfig.set(spilling(Tiny))
    PairJoin.resetRunsForTest()
    val got = rows
    got.size shouldBe wanted.size
    got.toSet shouldBe wanted.toSet
    val (_, splits, blocks) = PairJoin.runsForTest
    splits should be > 0
    blocks should be > 0
  }

  it should "give no row when a side is empty" in {
    Vector(
      "select l_id, r_name from l join r on l_k = r_k where r_size < 0",
      "select l_id, r_name from l join r on l_k = r_k where l_id < 0",
      "select count(*) as n, sum(r_size) as s from l join r on l_k = r_k where l_id < 0",
    ).foreach { sql =>
      withClue(s"$sql: ")(answer(sql, spilling(Tiny)) shouldBe answer(sql, base))
    }
  }

  "a left join" should "keep the rows without a partner" in {
    same("select l_id, l_k, r_name, r_size from l left join r on l_k = r_k", Small, Tiny, 0L)
    same("select l_id, r_name from l left join r on l_k = r_three", Small, Tiny)
    same("select l_id, r_day from l left join r on l_dec = r_dec", Small)
    same("select l_id, r_name from l left join r on l_hot = r_k", Tiny)
    same("select f_name, r_long from f left join r on f_k = r_hot", Tiny)
    same(
      "select l_k, count(r_name) as n, sum(r_size) as s from l left join r on l_k = r_k group by l_k",
      Small,
      Tiny,
    )
  }

  "a group" should "take the joined rows as they come" in {
    same(
      "select count(*) as n, sum(l_dec) as s, max(r_size) as m from l join r on l_k = r_k",
      Small,
    )
    same(
      "select r_name, count(*) as n, sum(l_dec) as s, min(l_long) as m from l join r on l_k = r_k group by r_name",
      Small,
      Tiny,
    )
    same(
      "select l_word, sum(r_size) as s from l join r on l_long = r_long group by l_word",
      Small,
      Tiny,
    )
    // A decimal and a date as keys, and a maximum of a date.
    same(
      "select l_dec, r_day, count(*) as n, max(l_day) as d from l join r on l_k = r_k group by l_dec, r_day",
      Small,
      Tiny,
    )
    same(
      "select r_day, sum(l_id) as s from l join r on l_k = r_k group by r_day having sum(l_id) > 700000",
      Small,
    )
    same(
      "select r_day, count(distinct l_word) as n from l join r on l_k = r_k group by r_day",
      Small,
    )
    same("select min(l_real) as a, max(l_real) as b from l join r on l_k = r_k", Small)
  }

  "a chain of joins" should "spill two right sides" in {
    same(
      "select l_id, r_name, s_name from l join r on l_k = r_k join s on l_long = s_long",
      Small,
      Tiny,
    )
    same(
      "select r_day, count(*) as n, sum(s_size) as s from l join r on l_k = r_k join s on r_long = s_long group by r_day",
      Small,
      Tiny,
    )
    same(
      "select l_id, r_name, f_name from l join r on l_k = r_k left join f on r_three = f_k where l_id < 60000",
      Small,
    )
    same(
      "select l_id, r_name, s_name from l left join r on l_k = r_k left join s on r_three = s_k",
      Small,
      Tiny,
    )
  }

  "a side that is read first" should "be written when it does not fit" in {
    // The keys of the left side filter the scan of the group on the right.
    same(
      "select l_id, n, m from l join (select r_three, count(*) as n, max(r_size) as m from r group by r_three) g on l_k = r_three",
      Tiny,
    )
    same("select l_id from l where l_k in (select r_three from r where r_size > 90)", Tiny)
    same(
      "select l_id from l where l_id < 50000 and not exists (select 1 from r where r_k = l_k)",
      Tiny,
    )
  }

  "a side in files" should "still keep the other scan from reading rows without a partner" in {
    // The keys of 12000 left rows go to files, and only their groups of `r` are made.
    val group = "(select r_three, count(*) as n, max(r_size) as m from r group by r_three)"
    Vector(
      s"select l_id, n, m from l join $group g on l_k = r_three where l_id < 12000",
      s"select l_id, n, m from l left join $group g on l_k = r_three where l_id < 12000",
      "select l_id, r_name from l join r on l_long = r_long where r_size < 9000",
    ).foreach { sql =>
      val wanted = answer(sql, base)
      RuntimeFilter.resetForTest()
      PairJoin.resetRunsForTest()
      withClue(s"$sql: ") {
        answer(sql, spilling(Tiny)) shouldBe wanted
        PairJoin.runsForTest._1 should be > 0
        RuntimeFilter.filtersBuiltForTest should be > 0
      }
    }
  }

  "order and limit" should "cut the rows of a spilled join" in {
    val sql = "select l_id, r_name from l join r on l_k = r_k order by l_id desc limit 50"
    same(sql, Small)
    EngineConfig.set(spilling(Tiny))
    dataset("select l_id, r_name from l join r on l_k = r_k").take(10).size shouldBe 10
    dataset("select l_id, r_name from l join r on l_k = r_k limit 10").collect().size shouldBe 10
    SpillStore.listForTest(spills) shouldBe empty
  }

  "a residual count" should "not keep every pair when spilling is on" in {
    // j01: the second condition is not a join key, and one day matches many rows. count(*)
    // sums the filtered pairs. Holding every pair fails a limit that still fits one piece.
    val sql = "select count(*) as n from l join r on l_day = r_day where l_long < r_long"
    def counted(conf: EngineConfig, limit: Option[Long]): Long =
      EngineConfig.set(conf)
      val options = QueryOptions(memoryLimitBytes = limit)
      Sql.run(sql, tables, Seq.empty[SqlParam], options) match
        case QueryResult.Value(Some(n), _) => n
        case other => fail(s"not a count: $other")
    val wanted = counted(base, None)
    counted(spilling(256L << 20), None) shouldBe wanted
    // The fixture has null keys and null longs. DuckDB is the oracle for the filtered count.
    DuckConformance.query(sql, tables) shouldBe List(Vector(Cell.Int64(wanted)))
    def refused(limit: Long): Boolean =
      try
        counted(base, Some(limit)) shouldBe wanted
        false
      catch case _: MemoryLimitExceededException => true
    def spilled(limit: Long): Boolean =
      try counted(spilling(256L << 20), Some(limit)) == wanted
      catch
        case _: MemoryLimitExceededException => false
    // One piece is smaller than every pair. Walk down until a limit refuses the held pairs
    // and still fits that piece. The clue names every step when none does.
    val limits = Vector(192L, 128L, 96L, 64L, 48L, 32L, 24L, 16L, 8L).map(_ << 20)
    val (found, seen) = limits.foldLeft((false, List.empty[String])) {
      case ((true, notes), _) => (true, notes)
      case ((_, notes), limit) =>
        val no = refused(limit)
        val yes = if no then spilled(limit) else false
        (no && yes, s"${limit >> 20}MiB refused=$no spilled=$yes" :: notes)
    }
    withClue(seen.reverse.mkString("; ") + ": ") {
      found shouldBe true
    }
  }

  "an empty residual count" should "agree with DuckDB when spilling is on" in {
    val emptyDir = Files.createTempDirectory("scarlet-join-empty")
    try
      def written(name: String, key: String, value: String) =
        val columns = Vector(
          WideInput.longs(key, new Array[Long](0)),
          WideInput.longs(value, new Array[Long](0)),
        )
        val path = emptyDir.resolve(s"$name.parquet")
        ParquetWriter.write(DatasetPlans.ofColumns(columns, 1), path, rowGroupRows = 16)
        Dataset.fromSource(ParquetReader.source(path, WideColumns(columns).fields))
      val input = Map("l" -> written("l", "l_k", "l_long"), "r" -> written("r", "r_k", "r_long"))
      val sql = "select count(*) as n from l join r on l_k = r_k where l_long < r_long"
      EngineConfig.set(spilling(1L << 20))
      val got = Sql.run(sql, input, Seq.empty[SqlParam], QueryOptions()) match
        case QueryResult.Value(Some(n), _) => n
        case other => fail(s"not a count: $other")
      got shouldBe 0L
      DuckConformance.query(sql, input) shouldBe List(Vector(Cell.Int64(0L)))
    finally
      val listed = Files.list(emptyDir)
      try listed.forEach(path => { val _ = Files.deleteIfExists(path) })
      finally listed.close()
      val _ = Files.deleteIfExists(emptyDir)
  }

  "a memory limit" should "refuse a join without spilling, and not with it" in {
    val sql = "select count(*) as n, max(r_name) as m, sum(r_size) as s from l join r on l_k = r_k"
    def limited(limit: Long, conf: EngineConfig) =
      EngineConfig.set(conf)
      dataset(sql).collect(QueryOptions(memoryLimitBytes = Some(limit))).toVector.map(_.cells)
    val wanted = answer(sql, base).keySet
    def refused(limit: Long): Boolean =
      try
        limited(limit, base).toSet shouldBe wanted
        false
      catch case _: MemoryLimitExceededException => true
    val limit = (16L to 1L by -1L).map(_ << 20).find(refused).getOrElse(fail("never refused"))
    PairJoin.resetRunsForTest()
    limited(limit, spilling(64L << 20)).toSet shouldBe wanted
    PairJoin.runsForTest._1 should be > 0
    SpillStore.listForTest(spills) shouldBe empty
  }

  it should "leave a join that spills its room, whatever the workers of a scan are doing" in {
    // The workers of the scan took all but a quarter of the limit, and a join needs more of a
    // small one. That failed 1 run in 30 at 4 MB and 1 in 10 at 3 MB.
    val sql = "select count(*) as n, max(r_name) as m, sum(r_size) as s from l join r on l_k = r_k"
    val wanted = answer(sql, base).keySet
    EngineConfig.set(spilling(64L << 20))
    for limit <- Vector(3L, 4L); _ <- 1 to 40 do
      val options = QueryOptions(memoryLimitBytes = Some(limit << 20))
      dataset(sql).collect(options).toVector.map(_.cells).toSet shouldBe wanted
  }

  "a join that has all it needs in memory" should "not write files" in {
    val sql = "select l_id, r_name, s_name from l join r on l_k = r_k join s on l_long = s_long"
    val wanted = answer(sql, base)
    PairJoin.resetRunsForTest()
    answer(sql, spilling(256L << 20)) shouldBe wanted
    PairJoin.runsForTest shouldBe ((0, 0, 0))
  }

  private val leaking = Vector(
    "select l_id, r_name, s_name from l join r on l_k = r_k join s on l_long = s_long",
    "select l_id, r_name from l left join r on l_hot = r_hot where l_id < 20",
    "select r_name, l_dec, count(*) as n from l join r on l_k = r_k group by r_name, l_dec",
    "select l_id, n from l join (select r_three, count(*) as n from r group by r_three) g on l_k = r_three",
  )

  /** Runs `sql` in a query of its own, and `check` before that query gives up its memory. */
  private def inQuery[A](
      sql: String,
      options: QueryOptions,
      conf: EngineConfig = spilling(Tiny),
  )(
      check: (QueryContext, () => Seq[ColumnBatch]) => A,
  ): A =
    EngineConfig.set(conf)
    val plan = dataset(sql).plan
    val query = QueryContext.of(conf, ScarletRuntime.get, options)
    QueryContext.run(query) { running =>
      TableScanRun.withBound(plan) {
        case Plan.RelOp(rel, sources) =>
          val op = PhysicalPlanner.physical(rel, sources)._1.getOrElse(fail(s"not columnar: $sql"))
          check(running, () => Executor.batches(op, running))
        case other => fail(s"not columnar: $other")
      }
    }

  "a finished join" should "have given back all memory" in {
    leaking.foreach { sql =>
      withClue(s"$sql: ") {
        inQuery(sql, QueryOptions.default) { (query, run) =>
          run().map(_.length).sum should be > 0
          query.memory.usedBytes shouldBe 0L
          query.memory.highWaterBytes should be > 0L
          SpillStore.listForTest(spills) shouldBe empty
        }
      }
    }
  }

  "a cancelled join" should "leave no file and no reservation" in {
    // Each checkpoint asks the token, so the join is stopped at many different places.
    leaking.foreach { sql =>
      Vector(1, 2, 3, 5, 8, 13, 21, 34, 55).foreach { files =>
        val token = CancellationToken()
        val failed =
          try
            inQuery(sql, QueryOptions(cancellation = Some(token))) { (query, run) =>
              val watch = new Thread(() =>
                while SpillStore.listForTest(spills).size < files && !Thread.interrupted() do
                  Thread.onSpinWait()
                token.cancel(),
              )
              watch.start()
              try
                val _ = run()
              finally
                watch.interrupt()
                watch.join()
                withClue(s"$sql after $files files: ")(query.memory.usedBytes shouldBe 0L)
            }
            false
          catch case _: ScarletCancellationException => true
        failed shouldBe true
        SpillStore.listForTest(spills) shouldBe empty
      }
    }
  }

  "a join that runs out of disk" should "fail and clean up" in {
    leaking.foreach { sql =>
      val conf = spilling(Tiny).copy(spillMaxBytes = 100000L)
      inQuery(sql, QueryOptions.default, conf) { (query, run) =>
        val error = intercept[Exception](run())
        Iterator
          .iterate[Throwable](error)(_.getCause)
          .takeWhile(_ != null)
          .map(_.getMessage)
          .mkString should include("maxBytes")
        query.memory.usedBytes shouldBe 0L
        SpillStore.listForTest(spills) shouldBe empty
      }
    }
  }

  "the hash of a join key" should "agree for equal keys of two sides" in {
    def one(column: com.ewoodbury.scarlet.columnar.internal.Column) =
      KeyHash.ofJoinKey(new ColumnBatch(Vector(column.logicalType), Vector(column), 2), 0)
    val whole = Validity.allValid(2)
    val cents = one(DecimalColumn.of(15, 2, Array(150L, -700L), whole, 2))
    val finer = one(DecimalColumn.of(18, 4, Array(15000L, -70000L), whole, 2))
    Vector(0, 1).foreach(row => cents(row) shouldBe finer(row))
    cents(0) should not be cents(1)
    // The codes differ, the texts do not.
    val words = one(DictUtf8Column.of(Array("a", "b"), Array(0, 1), whole, 2))
    val others = one(DictUtf8Column.of(Array("b", "x", "a"), Array(2, 0), whole, 2))
    Vector(0, 1).foreach(row => words(row) shouldBe others(row))
  }
