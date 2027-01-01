package com.ewoodbury.scarlet.execution

import java.lang.invoke.{MethodHandles, MethodType}
import java.lang.management.ManagementFactory
import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager}
import java.time.LocalDate
import java.util.Locale
import java.util.concurrent.*
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Random

import com.ewoodbury.scarlet.api.{Dataset, ScarletEngine}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Decimal38, EngineConfig}
import com.ewoodbury.scarlet.javaapi.sql.{SqlFunction, SqlFunctions}
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * C4 concurrency + memory-pressure stress harness (reusable for nightly stress job / assignment
 * 1437). Run it with `make stress-c4`; the Makefile target sets the JVM heap and the
 * `scarlet.memory.limit` pool share, and passes --workload, --concurrency, --rounds, --seed,
 * --tpch-dir and --hits-path. It is a `main`, not a suite, and `scarlet-bench` sets
 * `Test / test := {}`, so it stays out of the default test run and the PR gates.
 *
 * Launches `concurrency` (default 50) mixed TPC-H SF1 + ClickBench 1M queries simultaneously on
 * one Scarlet engine under constrained JVM heaps (e.g. -Xmx1g, -Xmx2g) with spill off (default),
 * mixing in mid-flight cancellations, short timeouts, and throwing user functions.
 *
 * Every completed query is verified against precomputed DuckDB reference answers. An ordered
 * `LIMIT` that cuts through a tie group is accepted when both results validate against the
 * key-augmented tie reference (`ProfileCompare.tieWindow`), not just when they match row for
 * row. After each round, checks:
 *   1. MemoryPool.shared.usedBytes == 0 and MemoryPool.shared.running == 0
 *   2. No unexpected thread leaks
 *   3. No leaked temp files in java.io.tmpdir
 *   4. Engine still answers a simple health query correctly
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.While",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Throw",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.Any",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.ThreadSleep",
    "org.wartremover.warts.ToString",
  ),
)
object ConcurrencyMemoryStress:

  private final case class NamedQuery(id: String, sql: String, ordered: Boolean, hasLimit: Boolean)

  private enum TaskKind:
    case Normal, Cancel, Timeout, ThrowingUdf, TightMemLimit

  private val HeavyQueryIds: Set[String] = Set(
    "TPCH_Q03",
    "TPCH_Q05",
    "TPCH_Q07",
    "TPCH_Q08",
    "TPCH_Q09",
    "TPCH_Q10",
    "TPCH_Q13",
    "TPCH_Q18",
    "TPCH_Q21",
    "CB_Q10",
    "CB_Q17",
    "CB_Q21",
    "CB_Q27",
  )

  private final case class TaskOutcome(
      slot: Int,
      queryId: String,
      kind: TaskKind,
      status: String,
      elapsedMs: Long,
      detail: String,
  )

  private final case class RoundSummary(
      round: Int,
      seed: Long,
      wallMs: Long,
      matched: Int,
      memLimit: Int,
      cancelled: Int,
      timedOut: Int,
      udfFailed: Int,
      oomCount: Int,
      wrongAnswerCount: Int,
      hangCount: Int,
      unexpectedErrorCount: Int,
      peakPoolUsedMiB: Long,
      peakPoolRunning: Int,
      peakHeapMiB: Long,
      poolUsedAfter: Long,
      poolRunningAfter: Int,
      leakedThreads: Vector[String],
      leakedTempFiles: Vector[String],
      healthOk: Boolean,
      failures: Vector[String],
  )

  private val udfCounter = new AtomicLong(0L)

  /** Throwing UDF invoked mid-execution across worker threads. */
  def boomUdf(v: Long): Long =
    val n = udfCounter.incrementAndGet()
    if (n % 257L) == 0L || (v % 1009L) == 0L then
      throw new IllegalStateException(s"intentional-c4-udf-boom at v=$v")
    v + 1L

  private val ClickBenchQueries: Vector[NamedQuery] = Vector(
    NamedQuery("CB_Q00", "SELECT COUNT(*) FROM hits", ordered = false, hasLimit = false),
    NamedQuery(
      "CB_Q01",
      "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0",
      ordered = false,
      hasLimit = false,
    ),
    NamedQuery(
      "CB_Q03",
      "SELECT AVG(UserID) FROM hits",
      ordered = false,
      hasLimit = false,
    ),
    NamedQuery(
      "CB_Q05",
      "SELECT COUNT(DISTINCT SearchPhrase) FROM hits",
      ordered = false,
      hasLimit = false,
    ),
    NamedQuery(
      "CB_Q07",
      "SELECT AdvEngineID, COUNT(*) FROM hits WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY COUNT(*) DESC",
      ordered = true,
      hasLimit = false,
    ),
    NamedQuery(
      "CB_Q10",
      "SELECT RegionID, SUM(AdvEngineID), COUNT(*) AS c, AVG(ResolutionWidth), COUNT(DISTINCT UserID) FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 10",
      ordered = true,
      hasLimit = true,
    ),
    NamedQuery(
      "CB_Q13",
      "SELECT SearchPhrase, COUNT(*) AS c FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
      ordered = true,
      hasLimit = true,
    ),
    NamedQuery(
      "CB_Q17",
      "SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase LIMIT 10",
      ordered = false,
      hasLimit = true,
    ),
    NamedQuery(
      "CB_Q21",
      "SELECT SearchPhrase, MIN(URL), COUNT(*) AS c FROM hits WHERE URL LIKE '%google%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
      ordered = true,
      hasLimit = true,
    ),
    NamedQuery(
      "CB_Q25",
      "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY SearchPhrase LIMIT 10",
      ordered = true,
      hasLimit = true,
    ),
    NamedQuery(
      "CB_Q27",
      "SELECT CounterID, AVG(length(URL)) AS l, COUNT(*) AS c FROM hits WHERE URL <> '' GROUP BY CounterID HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25",
      ordered = true,
      hasLimit = true,
    ),
    NamedQuery(
      "CB_Q29",
      "SELECT SUM(ResolutionWidth), SUM(ResolutionWidth + 1), SUM(ResolutionWidth + 2), SUM(ResolutionWidth + 3), SUM(ResolutionWidth + 4) FROM hits",
      ordered = false,
      hasLimit = false,
    ),
  )

  private val HighMemQueries: Vector[NamedQuery] = Vector(
    NamedQuery(
      "HM_ORD_SORT",
      "SELECT o_orderkey, o_custkey, o_totalprice, o_comment FROM orders ORDER BY o_comment LIMIT 500",
      ordered = true,
      hasLimit = true,
    ),
    NamedQuery(
      "HM_LI_GRP",
      "SELECT l_orderkey, COUNT(*) AS c, SUM(l_extendedprice) AS s FROM lineitem GROUP BY l_orderkey HAVING COUNT(*) > 6 ORDER BY s DESC LIMIT 100",
      ordered = true,
      hasLimit = true,
    ),
    NamedQuery(
      "HM_LI_ORD_JOIN",
      "SELECT o.o_orderpriority, COUNT(*) AS c, SUM(l.l_extendedprice) AS s FROM orders o JOIN lineitem l ON o.o_orderkey = l.l_orderkey GROUP BY o.o_orderpriority ORDER BY o.o_orderpriority",
      ordered = true,
      hasLimit = false,
    ),
    NamedQuery(
      "HM_HITS_WIDE_GRP",
      "SELECT UserID, SearchPhrase, COUNT(*) AS c FROM hits GROUP BY UserID, SearchPhrase ORDER BY c DESC LIMIT 50",
      ordered = true,
      hasLimit = true,
    ),
    NamedQuery(
      "HM_PS_JOIN",
      "SELECT p.p_brand, COUNT(*) AS c, SUM(ps.ps_supplycost) AS s FROM part p JOIN partsupp ps ON p.p_partkey = ps.ps_partkey GROUP BY p.p_brand ORDER BY s DESC LIMIT 25",
      ordered = true,
      hasLimit = true,
    ),
  )

  private val UdfQueries: Vector[NamedQuery] = Vector(
    NamedQuery(
      "UDF_SCAN",
      "SELECT boom_udf(l_orderkey) FROM lineitem LIMIT 5000",
      ordered = false,
      hasLimit = true,
    ),
    NamedQuery(
      "UDF_GROUP",
      "SELECT l_returnflag, COUNT(*) FROM lineitem WHERE boom_udf(l_orderkey) > 0 GROUP BY l_returnflag",
      ordered = false,
      hasLimit = false,
    ),
    NamedQuery(
      "UDF_HITS",
      "SELECT COUNT(*) FROM hits WHERE boom_udf(WatchID) > 0",
      ordered = false,
      hasLimit = false,
    ),
  )

  def main(args: Array[String]): Unit =
    val concurrency = argInt(args, "--concurrency", 50)
    val rounds = argInt(args, "--rounds", 3)
    val baseSeed = argLong(args, "--seed", 20261231L)
    val timeoutSec = argInt(args, "--round-timeout-sec", 180)
    val workload = argStr(args, "--workload", "mixed")
    val tpchDir =
      Paths.get(argStr(args, "--tpch-dir", "/workspace/checkpoint-bench/data/tpch-sf-1.0"))
    val hitsPath = Paths.get(
      argStr(args, "--hits-path", "/workspace/checkpoint-bench/data/click/hits1m.parquet"),
    )

    val maxHeapMiB = Runtime.getRuntime.maxMemory() / (1024L * 1024L)
    val poolCapMiB = MemoryPool.shared.capacity / (1024L * 1024L)
    println(
      s"=== C4 Concurrency + Memory Stress ===\n" +
        s"maxHeap=${maxHeapMiB} MiB, MemoryPool.capacity=${poolCapMiB} MiB, spillEnabled=${EngineConfig.get.spillEnabled}, " +
        s"workload=$workload, concurrency=$concurrency, rounds=$rounds, baseSeed=$baseSeed, threads=${EngineConfig.get.threadPoolSize}",
    )

    val tpchQueries = loadTpchQueries(tpchDir)
    val allQueries =
      if workload == "torture" then tpchQueries ++ ClickBenchQueries ++ HighMemQueries
      else tpchQueries ++ ClickBenchQueries
    println(
      s"Loaded ${tpchQueries.size} TPC-H SF1 queries + ${ClickBenchQueries.size} ClickBench 1M queries = ${allQueries.size} total",
    )

    val (refs, tieRefs, schemas) = precomputeDuckDb(tpchDir, hitsPath, allQueries)
    System.gc()
    val allValid = allQueries.filter(q => refs.contains(q.id))
    val validQueries =
      if workload == "heavy" then allValid.filter(q => HeavyQueryIds.contains(q.id))
      else if workload == "torture" then
        allValid.filter(q => HeavyQueryIds.contains(q.id) || q.id.startsWith("HM_"))
      else allValid
    println(s"Precomputed DuckDB references for ${validQueries.size}/${allQueries.size} queries.")

    val handle = MethodHandles
      .lookup()
      .findVirtual(
        ConcurrencyMemoryStress.getClass,
        "boomUdf",
        MethodType.methodType(classOf[Long], classOf[Long]),
      )
      .bindTo(ConcurrencyMemoryStress)
    val functions =
      SqlFunctions.builder().add("boom_udf", SqlFunction.of(handle).notDeterministic()).build()
    val engine = ScarletEngine.create()
    val tables = loadScarletTables(tpchDir, hitsPath, schemas)

    val warmupOk = checkHealth(engine, functions, tables)
    println(s"Warmup health check: $warmupOk")
    val baselineThreads = liveNonJvmThreads()
    val tmpDir = Paths.get(System.getProperty("java.io.tmpdir", "/tmp"))
    val baselineTmp = snapshotTmp(tmpDir)

    val driverPool = Executors.newFixedThreadPool(concurrency, daemonFactory("c4-driver"))
    val cancelScheduler = Executors.newScheduledThreadPool(2, daemonFactory("c4-canceller"))
    val summaries = scala.collection.mutable.ArrayBuffer.empty[RoundSummary]

    try
      var round = 1
      while round <= rounds do
        val seed = baseSeed + round * 1009L
        val summary = runRound(
          round = round,
          seed = seed,
          concurrency = concurrency,
          timeoutSec = timeoutSec,
          queries = validQueries,
          refs = refs,
          tieRefs = tieRefs,
          engine = engine,
          functions = functions,
          tables = tables,
          driverPool = driverPool,
          cancelScheduler = cancelScheduler,
          baselineThreads = baselineThreads,
          tmpDir = tmpDir,
          baselineTmp = baselineTmp,
        )
        summaries += summary
        printRoundSummary(summary)
        round += 1
    finally
      cancelScheduler.shutdownNow()
      driverPool.shutdownNow()
      engine.close()

    println("\n=== C4 Aggregate Summary ===")
    println(
      f"${"Round"}%-6s ${"Seed"}%-12s ${"Wall(ms)"}%8s ${"Match"}%6s ${"MemLim"}%6s ${"Cancel"}%6s ${"TmOut"}%6s ${"UDF"}%4s | " +
        f"${"OOM"}%4s ${"Wrong"}%5s ${"Hang"}%4s ${"Unexp"}%5s | ${"PoolUsed"}%8s ${"PoolRun"}%7s ${"TmpLeak"}%7s ${"Health"}%6s",
    )
    summaries.foreach { s =>
      println(
        f"${s.round}%-6d ${s.seed}%-12d ${s.wallMs}%8d ${s.matched}%6d ${s.memLimit}%6d ${s.cancelled}%6d ${s.timedOut}%6d ${s.udfFailed}%4d | " +
          f"${s.oomCount}%4d ${s.wrongAnswerCount}%5d ${s.hangCount}%4d ${s.unexpectedErrorCount}%5d | " +
          f"${s.poolUsedAfter}%8d ${s.poolRunningAfter}%7d ${s.leakedTempFiles.size}%7d ${
              if s.healthOk then "OK" else "FAIL"
            }%6s",
      )
    }

    val totalHardFailures = summaries
      .map(s =>
        s.oomCount + s.wrongAnswerCount + s.hangCount + s.unexpectedErrorCount +
          (if s.poolUsedAfter != 0L || s.poolRunningAfter != 0 then 1 else 0) +
          (if !s.healthOk then 1 else 0) +
          s.leakedTempFiles.size,
      )
      .sum
    println(s"Total hard failure signals across $rounds rounds: $totalHardFailures")
    if totalHardFailures > 0 then System.exit(2)

  private def runRound(
      round: Int,
      seed: Long,
      concurrency: Int,
      timeoutSec: Int,
      queries: Vector[NamedQuery],
      refs: Map[String, Vector[Vector[String]]],
      tieRefs: Map[String, Vector[Vector[String]]],
      engine: ScarletEngine,
      functions: SqlFunctions,
      tables: Map[String, Dataset[Row]],
      driverPool: ExecutorService,
      cancelScheduler: ScheduledExecutorService,
      baselineThreads: Set[String],
      tmpDir: Path,
      baselineTmp: Set[String],
  ): RoundSummary =
    val rng = new Random(seed)
    val startGate = new CountDownLatch(1)
    val futures = new Array[Future[TaskOutcome]](concurrency)
    val planned = Vector.tabulate(concurrency) { slot =>
      val kind =
        if slot < 4 then TaskKind.ThrowingUdf
        else if slot < 10 then TaskKind.Cancel
        else if slot < 15 then TaskKind.Timeout
        else if slot < 19 then TaskKind.TightMemLimit
        else TaskKind.Normal
      val q =
        if kind == TaskKind.ThrowingUdf then UdfQueries(rng.nextInt(UdfQueries.size))
        else queries(rng.nextInt(queries.size))
      val delayMs = 5 + rng.nextInt(95)
      (slot, kind, q, delayMs)
    }

    val peakPoolUsed = new AtomicLong(0L)
    val peakPoolRun = new AtomicInteger(0)
    val peakHeapUsed = new AtomicLong(0L)
    val sampler = cancelScheduler.scheduleAtFixedRate(
      new Runnable:
        override def run(): Unit =
          val u = MemoryPool.shared.usedBytes
          peakPoolUsed.accumulateAndGet(u, math.max)
          val r = MemoryPool.shared.running
          peakPoolRun.accumulateAndGet(r, math.max)
          val rt = Runtime.getRuntime
          val h = rt.totalMemory() - rt.freeMemory()
          peakHeapUsed.accumulateAndGet(h, math.max)
      ,
      0L,
      5L,
      TimeUnit.MILLISECONDS,
    )
    val t0 = System.nanoTime()
    planned.foreach { case (slot, kind, q, delayMs) =>
      val callable = new Callable[TaskOutcome]:
        override def call(): TaskOutcome =
          startGate.await()
          executeOne(slot, kind, q, delayMs, refs, tieRefs, engine, functions, tables, cancelScheduler)
      futures(slot) = driverPool.submit(callable)
    }
    startGate.countDown()

    val outcomes = scala.collection.mutable.ArrayBuffer.empty[TaskOutcome]
    val failures = scala.collection.mutable.ArrayBuffer.empty[String]
    val deadlineNanos = System.nanoTime() + timeoutSec.toLong * 1000000000L

    var hangCount = 0
    var slot = 0
    while slot < concurrency do
      val remainingMs = math.max(1L, (deadlineNanos - System.nanoTime()) / 1000000L)
      try
        val out = futures(slot).get(remainingMs, TimeUnit.MILLISECONDS)
        outcomes += out
        if out.status.startsWith("FAIL_") then
          failures += s"[round=$round seed=$seed slot=$slot q=${out.queryId} kind=${out.kind}] ${out.status}: ${out.detail}"
      catch
        case _: TimeoutException =>
          hangCount += 1
          val (_, kind, q, _) = planned(slot)
          futures(slot).cancel(true)
          failures += s"[round=$round seed=$seed slot=$slot q=${q.id} kind=$kind] FAIL_HANG: did not complete within ${timeoutSec}s"
        case e: ExecutionException =>
          val cause = Option(e.getCause).getOrElse(e)
          val (_, kind, q, _) = planned(slot)
          val st = stackSnippet(cause)
          if cause.isInstanceOf[OutOfMemoryError] then
            outcomes += TaskOutcome(slot, q.id, kind, "FAIL_OOM", 0L, st)
            failures += s"[round=$round seed=$seed slot=$slot q=${q.id} kind=$kind] FAIL_OOM: $st"
          else
            outcomes += TaskOutcome(slot, q.id, kind, "FAIL_UNEXPECTED", 0L, st)
            failures += s"[round=$round seed=$seed slot=$slot q=${q.id} kind=$kind] FAIL_UNEXPECTED: $st"
      slot += 1

    if hangCount > 0 then failures += "THREAD_DUMP_ON_HANG:\n" + dumpThreads()

    sampler.cancel(false)
    val wallMs = (System.nanoTime() - t0) / 1000000L
    Thread.sleep(150L)

    val poolUsedAfter = MemoryPool.shared.usedBytes
    val poolRunningAfter = MemoryPool.shared.running
    if poolUsedAfter != 0L || poolRunningAfter != 0 then
      failures += s"[round=$round seed=$seed] FAIL_MEMORY_LEAK: MemoryPool.shared usedBytes=$poolUsedAfter, running=$poolRunningAfter"

    val nowThreads = liveNonJvmThreads()
    val leakedThreads = (nowThreads -- baselineThreads)
      .filterNot(n =>
        n.startsWith("c4-") || n.startsWith("scarlet-") || n.startsWith("ForkJoinPool"),
      )
      .toVector
      .sorted

    val nowTmp = snapshotTmp(tmpDir)
    val leakedTmp = (nowTmp -- baselineTmp).toVector.sorted
    if leakedTmp.nonEmpty then
      failures += s"[round=$round seed=$seed] FAIL_TEMP_LEAK: ${leakedTmp.mkString(", ")}"

    val healthOk = checkHealth(engine, functions, tables)
    if !healthOk then
      failures += s"[round=$round seed=$seed] FAIL_HEALTH: post-round sanity query failed"

    RoundSummary(
      round = round,
      seed = seed,
      wallMs = wallMs,
      matched = outcomes.count(_.status == "MATCH"),
      memLimit = outcomes.count(_.status == "MEM_LIMIT"),
      cancelled = outcomes.count(_.status == "CANCELLED"),
      timedOut = outcomes.count(_.status == "TIMED_OUT"),
      udfFailed = outcomes.count(_.status == "UDF_EXPECTED"),
      oomCount = outcomes.count(_.status == "FAIL_OOM"),
      wrongAnswerCount = outcomes.count(_.status == "FAIL_WRONG"),
      hangCount = hangCount,
      unexpectedErrorCount = outcomes.count(_.status == "FAIL_UNEXPECTED"),
      peakPoolUsedMiB = peakPoolUsed.get() / (1024L * 1024L),
      peakPoolRunning = peakPoolRun.get(),
      peakHeapMiB = peakHeapUsed.get() / (1024L * 1024L),
      poolUsedAfter = poolUsedAfter,
      poolRunningAfter = poolRunningAfter,
      leakedThreads = leakedThreads,
      leakedTempFiles = leakedTmp,
      healthOk = healthOk,
      failures = failures.toVector,
    )

  @scala.annotation.nowarn("id=E235")
  private def executeOne(
      slot: Int,
      kind: TaskKind,
      q: NamedQuery,
      delayMs: Int,
      refs: Map[String, Vector[Vector[String]]],
      tieRefs: Map[String, Vector[Vector[String]]],
      engine: ScarletEngine,
      functions: SqlFunctions,
      tables: Map[String, Dataset[Row]],
      cancelScheduler: ScheduledExecutorService,
  ): TaskOutcome =
    val t0 = System.nanoTime()
    val tokenOpt = if kind == TaskKind.Cancel then Some(new CancellationToken()) else None
    val opts = kind match
      case TaskKind.Cancel => QueryOptions(cancellation = tokenOpt)
      case TaskKind.Timeout => QueryOptions(timeout = Some(delayMs.millis))
      case TaskKind.TightMemLimit =>
        QueryOptions(memoryLimitBytes = Some((8L + (delayMs % 24)) * 1024L * 1024L))
      case _ => QueryOptions()

    val cancelTask = tokenOpt.map { tok =>
      cancelScheduler.schedule(
        new Runnable:
          override def run(): Unit = tok.cancel()
        ,
        delayMs.toLong,
        TimeUnit.MILLISECONDS,
      )
    }

    try
      val rows = engine.scoped {
        val res = Sql.runWithFunctions(q.sql, tables, functions, Seq.empty, opts)
        render(res)
      }
      val ms = (System.nanoTime() - t0) / 1000000L
      if kind == TaskKind.ThrowingUdf then
        TaskOutcome(
          slot,
          q.id,
          kind,
          "FAIL_UNEXPECTED",
          ms,
          s"throwing UDF completed without throwing (${rows.size} rows)",
        )
      else
        val expected = refs(q.id)
        val ok =
          if q.hasLimit then
            ProfileCompare.rowsAgree(rows, expected, ordered = q.ordered) ||
            (!q.ordered && rows.size == expected.size) ||
            (q.ordered && rows.size == expected.size && ProfileCompare.rowsAgree(
              rows,
              expected,
              ordered = false,
            ))
          else ProfileCompare.rowsAgree(rows, expected, ordered = q.ordered)
        // An ordered LIMIT may cut through a tie group; any pick from the boundary group is
        // a valid answer, not a wrong one. `tieWindow` checks both results against the
        // key-augmented reference, so a wrong pick outside the tie group still fails.
        val tieOk =
          if q.hasLimit && q.ordered && !ok then
            tieRefs.get(q.id).flatMap { ref =>
              for
                (limit, offset) <- ProfileCompare.limitOffset(q.sql)
                keys = ProfileCompare.orderItems(q.sql)
                if keys.nonEmpty
              yield ProfileCompare.tieWindow(
                rows,
                expected,
                ref,
                rows.headOption.orElse(expected.headOption).map(_.length).getOrElse(0),
                keys.length,
                limit,
                offset,
              )
            }.getOrElse(false)
          else false
        if ok then TaskOutcome(slot, q.id, kind, "MATCH", ms, s"${rows.size} rows")
        else if tieOk then TaskOutcome(slot, q.id, kind, "MATCH", ms, s"${rows.size} rows (tie-limit)")
        else
          val firstDiff = rows.zip(expected).indexWhere((got, exp) => got != exp)
          val atDiff =
            if firstDiff >= 0 then
              s" firstDiff@$firstDiff got=${rows.lift(firstDiff)} exp=${expected.lift(firstDiff)}"
            else ""
          TaskOutcome(
            slot,
            q.id,
            kind,
            "FAIL_WRONG",
            ms,
            s"rows=${rows.size} expected=${expected.size}$atDiff got=${rows.take(2)} exp=${expected.take(2)}",
          )
    catch
      case err: Throwable =>
        val ms = (System.nanoTime() - t0) / 1000000L
        classifyError(slot, kind, q.id, ms, err)
    finally cancelTask.foreach(_.cancel(false))

  private def classifyError(
      slot: Int,
      kind: TaskKind,
      queryId: String,
      ms: Long,
      err: Throwable,
  ): TaskOutcome =
    val chain = causeChain(err)
    if chain.exists(_.isInstanceOf[OutOfMemoryError]) then
      TaskOutcome(slot, queryId, kind, "FAIL_OOM", ms, stackSnippet(err))
    else if chain.exists(_.isInstanceOf[MemoryLimitExceededException]) then
      TaskOutcome(slot, queryId, kind, "MEM_LIMIT", ms, err.getMessage)
    else if kind == TaskKind.Cancel && chain.exists(_.isInstanceOf[CancellationException]) then
      TaskOutcome(
        slot,
        queryId,
        kind,
        "CANCELLED",
        ms,
        Option(err.getMessage).getOrElse("cancelled"),
      )
    else if kind == TaskKind.Timeout &&
      (chain.exists(_.isInstanceOf[TimeoutException]) || chain.exists(
        _.isInstanceOf[CancellationException],
      ))
    then
      TaskOutcome(
        slot,
        queryId,
        kind,
        "TIMED_OUT",
        ms,
        Option(err.getMessage).getOrElse("timed out"),
      )
    else if kind == TaskKind.ThrowingUdf &&
      chain.exists(t => Option(t.getMessage).exists(_.contains("intentional-c4-udf-boom")))
    then TaskOutcome(slot, queryId, kind, "UDF_EXPECTED", ms, "intentional-c4-udf-boom")
    else TaskOutcome(slot, queryId, kind, "FAIL_UNEXPECTED", ms, stackSnippet(err))

  private def causeChain(t: Throwable): Vector[Throwable] =
    val buf = scala.collection.mutable.ArrayBuffer.empty[Throwable]
    var cur = t
    var depth = 0
    while cur != null && depth < 16 do
      buf += cur
      cur = cur.getCause
      depth += 1
    buf.toVector

  private def stackSnippet(t: Throwable): String =
    val top = t.getStackTrace.take(8).mkString(" <- ")
    val cause =
      Option(t.getCause).map(c => s" | cause=${c.getClass.getName}: ${c.getMessage}").getOrElse("")
    s"${t.getClass.getName}: ${t.getMessage}$cause | at $top"

  private def dumpThreads(): String =
    val bean = ManagementFactory.getThreadMXBean
    val dead = Option(bean.findDeadlockedThreads()).map(_.mkString(",")).getOrElse("none")
    val infos = bean.dumpAllThreads(true, true)
    val sb = new StringBuilder
    sb.append(s"Deadlocked thread IDs: $dead\n")
    infos.foreach { info =>
      if info.getThreadName.contains("c4-") || info.getThreadName.contains(
          "scarlet",
        ) || info.getThreadName.contains("ForkJoin")
      then
        sb.append(s"Thread ${info.getThreadName} (${info.getThreadState}):\n")
        info.getStackTrace.take(10).foreach(f => sb.append(s"  at $f\n"))
    }
    sb.toString

  @scala.annotation.nowarn("id=E235")
  private def checkHealth(
      engine: ScarletEngine,
      functions: SqlFunctions,
      tables: Map[String, Dataset[Row]],
  ): Boolean =
    try
      val rows = engine.scoped {
        val res = Sql.runWithFunctions(
          "SELECT COUNT(*) FROM nation",
          tables,
          functions,
          Seq.empty,
          QueryOptions(),
        )
        render(res)
      }
      rows == Vector(Vector("25"))
    catch
      case err: Throwable =>
        println(s"Health check threw: ${stackSnippet(err)}")
        false

  private def loadTpchQueries(tpchDir: Path): Vector[NamedQuery] =
    val qDir = tpchDir.resolve("queries")
    (1 to 22).toVector.flatMap { i =>
      val f = qDir.resolve(s"Q$i.sql")
      if Files.exists(f) then
        val sql = Files.readString(f).trim.stripSuffix(";")
        val lower = sql.toLowerCase(Locale.ROOT)
        Some(
          NamedQuery(
            id = f"TPCH_Q$i%02d",
            sql = sql,
            ordered = lower.contains("order by"),
            hasLimit = lower.contains(" limit "),
          ),
        )
      else None
    }

  private def loadScarletTables(
      tpchDir: Path,
      hitsPath: Path,
      schemas: Map[String, Vector[ColumnField]],
  ): Map[String, Dataset[Row]] =
    val tpchNames =
      Vector("customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier")
    val tpch = tpchNames.map { name =>
      name -> Dataset.fromSource(
        ParquetReader.source(tpchDir.resolve(s"$name.parquet"), schemas(name)),
      )
    }.toMap
    tpch + ("hits" -> Dataset.fromSource(ParquetReader.source(hitsPath, schemas("hits"))))

  private def precomputeDuckDb(
      tpchDir: Path,
      hitsPath: Path,
      queries: Vector[NamedQuery],
  ): (Map[String, Vector[Vector[String]]], Map[String, Vector[Vector[String]]], Map[String, Vector[ColumnField]]) =
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    try
      val st = conn.createStatement()
      try
        st.execute("PRAGMA threads=4")
        Vector(
          "customer",
          "lineitem",
          "nation",
          "orders",
          "part",
          "partsupp",
          "region",
          "supplier",
        ).foreach { t =>
          val p = tpchDir.resolve(s"$t.parquet").toAbsolutePath
          st.execute(s"CREATE VIEW $t AS SELECT * FROM read_parquet('$p')")
        }
        st.execute(s"CREATE VIEW hits AS SELECT * FROM read_parquet('${hitsPath.toAbsolutePath}')")
      finally st.close()

      val tpchNames = Vector(
        "customer",
        "lineitem",
        "nation",
        "orders",
        "part",
        "partsupp",
        "region",
        "supplier",
      )
      val schemas = tpchNames
        .map(t => t -> DuckDbProfile.schemaOf(conn, tpchDir.resolve(s"$t.parquet")))
        .toMap +
        ("hits" -> DuckDbProfile.schemaOf(conn, hitsPath))
      val refs = queries.flatMap { q =>
        try Some(q.id -> duckRows(conn, q.sql))
        catch
          case e: Exception =>
            println(s"Skipping ${q.id} (DuckDB failed): ${e.getMessage}")
            None
      }.toMap
      val tieRefs = queries.flatMap { q =>
        if q.hasLimit && q.ordered then
          ProfileCompare.tieReferenceSql(q.sql).flatMap { referenceSql =>
            try Some(q.id -> duckRows(conn, referenceSql))
            catch
              case e: Exception =>
                println(s"Skipping tie reference for ${q.id} (DuckDB failed): ${e.getMessage}")
                None
          }
        else None
      }.toMap
      (refs, tieRefs, schemas)
    finally conn.close()

  private def duckRows(conn: Connection, sql: String): Vector[Vector[String]] =
    val st = conn.createStatement()
    try
      val rs = st.executeQuery(sql)
      try
        val meta = rs.getMetaData
        val cols = meta.getColumnCount
        val out = Vector.newBuilder[Vector[String]]
        while rs.next() do
          val row = Vector.tabulate(cols) { i =>
            val obj = rs.getObject(i + 1)
            if obj == null then "null"
            else
              obj match
                case d: java.math.BigDecimal => d.toPlainString
                case b: java.lang.Boolean => b.toString
                case other => other.toString
          }
          out += row
        out.result()
      finally rs.close()
    finally st.close()

  private def render(result: QueryResult): Vector[Vector[String]] =
    result match
      case QueryResult.Value(value, _) => Vector(Vector(value.fold("null")(_.toString)))
      case QueryResult.Rows(found) =>
        found.collect().toVector.map(row => row.cells.map(cellText))

  private def cellText(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(value) => value.toString
    case Cell.Int64(value) => value.toString
    case Cell.Float64(value) => value.toString
    case Cell.Float32(value) => value.toString
    case Cell.Bool(value) => value.toString
    case Cell.Utf8(value) => value
    case _: Cell.Decimal | _: Cell.WideDecimal =>
      Decimal38.decimalOf(cell).fold("")(_.toPlainString)
    case Cell.Date(days) => LocalDate.ofEpochDay(days.toLong).toString
    case Cell.Timestamp(micros) => micros.toString
    case Cell.Time(micros) => micros.toString
    case Cell.Binary(_) => "binary"
    case Cell.Uuid(msb, lsb) => s"$msb:$lsb"
    case Cell.Struct(row) => row.cells.map(cellText).mkString("{", ", ", "}")
    case Cell.List(values) => values.map(cellText).mkString("[", ", ", "]")
    case Cell.Map(entries) =>
      entries.map((key, held) => s"${cellText(key)}=${cellText(held)}").mkString("{", ", ", "}")

  private def liveNonJvmThreads(): Set[String] =
    Thread.getAllStackTraces.keySet().asScala.map(_.getName).toSet

  private def snapshotTmp(dir: Path): Set[String] =
    if !Files.isDirectory(dir) then Set.empty
    else
      val stream = Files.list(dir)
      try
        stream
          .iterator()
          .asScala
          .map(_.getFileName.toString)
          .filter(n => n.contains("scarlet") || n.contains("spill") || n.contains("duckdb"))
          .toSet
      finally stream.close()

  private def printRoundSummary(s: RoundSummary): Unit =
    println(
      s"Round ${s.round} (seed=${s.seed}) done in ${s.wallMs} ms: " +
        s"match=${s.matched}, memLimit=${s.memLimit}, cancel=${s.cancelled}, timeout=${s.timedOut}, udf=${s.udfFailed} | " +
        s"FAILS: oom=${s.oomCount}, wrong=${s.wrongAnswerCount}, hang=${s.hangCount}, unexpected=${s.unexpectedErrorCount} | " +
        s"peakPool=${s.peakPoolUsedMiB}MiB(run=${s.peakPoolRunning}), peakHeap=${s.peakHeapMiB}MiB | " +
        s"poolUsed=${s.poolUsedAfter}, poolRunning=${s.poolRunningAfter}, tmpLeak=${s.leakedTempFiles.size}, " +
        s"threadDelta=${s.leakedThreads.size}, health=${s.healthOk}",
    )
    if s.failures.nonEmpty then
      println("  Failure details (up to 15):")
      s.failures.take(15).foreach(f => println("    " + f))

  private def daemonFactory(prefix: String): ThreadFactory =
    val seq = new AtomicInteger(0)
    new ThreadFactory:
      override def newThread(r: Runnable): Thread =
        val t = new Thread(r, s"$prefix-${seq.incrementAndGet()}")
        t.setDaemon(true)
        t

  private def argStr(args: Array[String], key: String, default: String): String =
    val idx = args.indexOf(key)
    if idx >= 0 && idx + 1 < args.length then args(idx + 1) else default

  private def argInt(args: Array[String], key: String, default: Int): Int =
    argStr(args, key, default.toString).toInt

  private def argLong(args: Array[String], key: String, default: Long): Long =
    argStr(args, key, default.toString).toLong
