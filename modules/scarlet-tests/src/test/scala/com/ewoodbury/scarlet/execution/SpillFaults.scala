package com.ewoodbury.scarlet.execution

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong, AtomicReference}
import java.util.concurrent.{CancellationException, Executors, TimeUnit}

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Random
import scala.util.control.NonFatal

import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset, ScarletEngine}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1583 (H16) long-running spill-fault probe: a full disk (`ulimit -f`), killed and
 * exiting processes, two processes sharing one folder, 20 cancellation and timeout moments for
 * each of the five shapes, and 32 concurrent queries under one shared cap. Uses only public API
 * (`ScarletEngine`, SQL over Parquet) for the workload. Run with `make spill-faults`.
 */
@scala.annotation.nowarn("id=E235") // Tests intentionally capture Throwable from worker threads.
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.ThreadSleep",
    "org.wartremover.warts.IterableOps",
    "org.wartremover.warts.Throw",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.ToString",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.While",
    "org.wartremover.warts.Nothing",
  ),
)
object SpillFaults extends Matchers:

  private val queries = Vector(
    "sort" -> "select id, v from t order by v desc, id",
    "group" -> "select k, w, count(*) as n, sum(v) as s from t group by k, w",
    "join" -> "select a.id, b.v from t a join t b on a.id = b.id",
    "window" -> "select id, row_number() over (partition by k order by id) as r from t",
    "distinct" -> "select k, count(distinct w) as n from t group by k",
  )

  private val classes: String =
    Option(System.getenv("SPILL_FAULTS_CLASSPATH"))
      .filter(_.nonEmpty)
      .orElse(Option(System.getProperty("spill.faults.classpath")).filter(_.nonEmpty))
      .orElse {
        val file = Path.of(System.getProperty("user.dir"), "target", "spill-faults.classpath")
        if Files.isRegularFile(file) then
          Files.readAllLines(file).asScala.lastOption.map(_.trim).filter(_.nonEmpty)
        else None
      }
      .getOrElse(System.getProperty("java.class.path"))
  private val javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString
  private val child = "com.ewoodbury.scarlet.execution.SpillFaultsChild"

  def main(args: Array[String]): Unit =
    ExecutionModuleSupport.initialize()
    warmPool()
    val root = Files.createTempDirectory("scarlet-spill-faults")
    val failures = new AtomicInteger(0)
    try
      val rows = 50000
      val tablePath = root.resolve("t.parquet")
      val bigPath = root.resolve("big.parquet")
      writeTable(tablePath, rows)
      writeTable(bigPath, rows * 4)
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(tablePath)))
      val bigTables = Map("t" -> Dataset.fromSource(ParquetReader.source(bigPath)))
      val expected = expectedRows(tables)
      val bigExpected = expectedRows(bigTables)

      println("== defaults ==")
      val defaultOptions = EngineOptions()
      println(s"threads=${defaultOptions.threads} spill=${defaultOptions.spill
          .map(s => s"${s.directory} maxBytes=${s.maxBytes}")}")
      println(s"spillBudgetBytes=${EngineConfig.processDefault.spillBudgetBytes}")
      println(s"java.io.tmpdir=${System.getProperty("java.io.tmpdir")}")

      println("== full disk (ulimit -f 16 blocks) ==")
      runCase(failures, "full-disk") {
        val dir = Files.createTempDirectory(root, "full-disk-")
        val script =
          s"ulimit -f 16; exec '$javaBin' -XX:-UsePerfData -cp '$classes' $child full-disk '$tablePath' '$dir'"
        val process = new ProcessBuilder("sh", "-c", script).redirectErrorStream(true).start()
        val completed = process.waitFor(120L, TimeUnit.SECONDS)
        val output = new String(process.getInputStream.readAllBytes(), StandardCharsets.UTF_8).trim
        completed shouldBe true
        output should include("CHILD_RESULT")
        output should include("resource=true")
        output should include("spill folder")
        output should include("SpillOptions.directory")
        process.exitValue() shouldBe 0
        artifactsUnder(dir) shouldBe empty
      }

      println("== process stops: kill -9, SIGTERM, System.exit ==")
      Vector(("hold", "kill -9", true), ("hold", "SIGTERM", false), ("exit", "System.exit", false))
        .foreach { (mode, label, force) =>
          runCase(failures, s"process-$label") {
            val dir = Files.createTempDirectory(root, s"process-$label-")
            val process = startChild(mode, bigPath, dir)
            try
              val ready = readUntilReady(process)
              ready should include("READY")
              if artifactsUnder(dir).isEmpty then
                throw new AssertionError("expected spill artifacts")
              if force then process.destroyForcibly()
              else process.destroy()
              process.waitFor(30L, TimeUnit.SECONDS) shouldBe true
            finally if process.isAlive then process.destroyForcibly()
            // The next weighted query opens a store, sweeps the dead process folder, and answers.
            withTinyEngine(dir) { engine =>
              val result = measured(engine, queries.headOption.map(_._2).getOrElse(""), bigTables)
              bigExpected("sort") shouldBe render(result.result.toList.map(_.cells)).sorted
            }
            artifactsUnder(dir) shouldBe empty
            MemoryPool.shared.usedBytes shouldBe 0L
          }
        }

      println("== two processes sharing one folder ==")
      runCase(failures, "shared-folder") {
        val dir = Files.createTempDirectory(root, "shared-")
        val process = startChild("hold", bigPath, dir)
        try
          readUntilReady(process) should include("READY")
          val engine = tinyEngine(dir)
          try
            val result = new AtomicReference[Option[List[Vector[Cell]]]](None)
            val error = new AtomicReference[Option[Throwable]](None)
            val worker = new Thread(() =>
              try
                val found = measured(engine, queries.headOption.map(_._2).getOrElse(""), bigTables)
                result.set(Some(found.result.toList.map(_.cells)))
              catch case thrown: Throwable => error.set(Some(thrown)),
            )
            worker.start()
            waitForProcessFolders(dir, 2, 30000L)
            process.destroyForcibly()
            process.waitFor(30L, TimeUnit.SECONDS) shouldBe true
            worker.join(120000L)
            worker.isAlive shouldBe false
            error.get() shouldBe None
            render(result.get().getOrElse(List.empty[Vector[Cell]])).sorted shouldBe bigExpected(
              "sort",
            )
          finally engine.close()
          withTinyEngine(dir) { engine =>
            val _ = measured(engine, queries.headOption.map(_._2).getOrElse(""), tables)
          }
          artifactsUnder(dir) shouldBe empty
        finally if process.isAlive then process.destroyForcibly()
      }

      println("== 20 cancel and timeout moments per shape ==")
      val seed = 20270101L
      println(s"fixed seed=$seed")
      val random = new Random(seed)
      queries.foreach { (name, sql) =>
        val dir = Files.createTempDirectory(root, s"moments-$name-")
        withTinyEngine(dir) { engine =>
          val baselineStart = System.nanoTime()
          val baseline = measured(engine, sql, tables)
          val baselineMs = math.max(1L, (System.nanoTime() - baselineStart) / 1000000L)
          println(s"$name baseline=${baselineMs}ms spills=${baseline.metrics.spillFileCount}")
          var cancelled = 0
          var timedOut = 0
          var completed = 0
          (0 until 20).foreach { attempt =>
            val delayMs = 1L + random.nextInt(math.max(1, (baselineMs * 3L).toInt))
            val token = CancellationToken()
            val plan = dataset(engine, sql, tables)
            val cancelThread = new Thread(() =>
              try
                Thread.sleep(delayMs)
                token.cancel()
              catch case _: InterruptedException => (),
            )
            cancelThread.start()
            try
              val found = engine.scoped(
                QueryOptions.using(QueryOptions(cancellation = Some(token)))(plan.collect()),
              )
              completed += 1
              render(found.toList.map(_.cells)).sorted shouldBe expected(name)
            catch
              case _: ScarletCancelledException => cancelled += 1
              case _: CancellationException => cancelled += 1
              case thrown: Throwable =>
                throw new AssertionError(s"$name cancel $attempt unexpected $thrown", thrown)
            finally cancelThread.join()
            artifactsUnder(dir) shouldBe empty
            MemoryPool.shared.usedBytes shouldBe 0L

            val timeoutDelay = 1L + random.nextInt(math.max(1, (baselineMs * 3L).toInt))
            val timeoutPlan = dataset(engine, sql, tables)
            try
              val found = engine.scoped(
                timeoutPlan.collect(QueryOptions(timeout = Some(timeoutDelay.millis))),
              )
              completed += 1
              render(found.toList.map(_.cells)).sorted shouldBe expected(name)
            catch
              case _: java.util.concurrent.TimeoutException => timedOut += 1
              case thrown: Throwable =>
                throw new AssertionError(s"$name timeout $attempt unexpected $thrown", thrown)
            artifactsUnder(dir) shouldBe empty
            MemoryPool.shared.usedBytes shouldBe 0L
            if attempt < 2 then
              checkQuery(engine, queries.headOption.map(_._2).getOrElse(""), tables, expected)
          }
          println(
            s"$name cancel: cancelled=$cancelled completed=$completed, timeout: timedOut=$timedOut",
          )
        }
      }

      println("== -Dscarlet.spill=false ==")
      runCase(failures, "spill-off") {
        val tmp = Files.createTempDirectory(root, "spill-off-tmp-")
        val script =
          s"exec '$javaBin' -XX:-UsePerfData -Dscarlet.spill=false -Djava.io.tmpdir='$tmp' -cp '$classes' $child spill-off '$tablePath'"
        val process = new ProcessBuilder("sh", "-c", script).redirectErrorStream(true).start()
        val completed = process.waitFor(120L, TimeUnit.SECONDS)
        val output = new String(process.getInputStream.readAllBytes(), StandardCharsets.UTF_8).trim
        completed shouldBe true
        output should include("MemoryLimitExceededException")
        output should include("defaultDir=false")
        process.exitValue() shouldBe 0
        Files.exists(tmp.resolve("scarlet-spill")) shouldBe false
      }

      println("== 32 concurrent queries under one shared cap ==")
      runCase(failures, "load") {
        val seconds =
          Option(System.getenv("SPILL_FAULTS_LOAD_SECONDS")).flatMap(_.toIntOption).getOrElse(40)
        println(s"load duration=${seconds}s")
        val dir = Files.createTempDirectory(root, "load-")
        val engine = tinyEngine(dir, maxBytes = 8L << 20, threads = 8)
        try
          val stop = new AtomicBoolean(false)
          val taskErrors = new AtomicReference[Vector[String]](Vector.empty)
          val successes = new AtomicLong(0L)
          val namedErrors = new AtomicLong(0L)
          val pool = Executors.newFixedThreadPool(32)
          val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds.toLong)
          (0 until 32).foreach { task =>
            val job: Runnable = () =>
              val random = new Random(seed + task)
              var localErrors = Vector.empty[String]
              try
                while System.nanoTime() < deadline && !stop.get() do
                  val shape = task % queries.size
                  val (name, sql) = queries.lift(shape).getOrElse(("sort", ""))
                  val plan = dataset(engine, sql, tables)
                  val options =
                    if task % 10 == 9 then
                      val token = CancellationToken()
                      val canceller = new Thread(() =>
                        try
                          Thread.sleep(1L + random.nextInt(20))
                          token.cancel()
                        catch case _: InterruptedException => (),
                      )
                      canceller.setDaemon(true)
                      canceller.start()
                      QueryOptions(cancellation = Some(token))
                    else if task % 15 == 14 then
                      QueryOptions(timeout = Some((1L + random.nextInt(20)).millis))
                    else QueryOptions.default
                  try
                    val found = engine.scoped(QueryOptions.using(options)(plan.collect()))
                    successes.incrementAndGet()
                    if render(found.toList.map(_.cells)).sorted != expected(name) then
                      localErrors = localErrors :+ s"$name task=$task wrong rows"
                  catch
                    case _: ScarletCancelledException | _: java.util.concurrent.TimeoutException |
                        _: ScarletResourceException =>
                      namedErrors.incrementAndGet()
                    case thrown: Throwable =>
                      localErrors = localErrors :+ s"$name task=$task unexpected $thrown"
              catch case thrown: Throwable => localErrors = localErrors :+ s"task=$task $thrown"
              if localErrors.nonEmpty then
                taskErrors.updateAndGet(old => (old ++ localErrors).take(20))
            pool.submit(job)
          }
          val sampler = new Thread(() =>
            try
              while !stop.get() do
                val used = directoryBytes(dir)
                maxDisk.updateAndGet(old => math.max(old, used))
                val fds = openFds()
                if fds >= 0L then maxFds.updateAndGet(old => math.max(old, fds))
                Thread.sleep(25L)
            catch case _: InterruptedException => (),
          )
          sampler.start()
          Thread.sleep(TimeUnit.SECONDS.toMillis(seconds.toLong))
          stop.set(true)
          pool.shutdown()
          val finished = pool.awaitTermination(120L, TimeUnit.SECONDS)
          sampler.join(5000L)
          finished shouldBe true
          println(
            s"load completed successes=${successes.get()} namedErrors=${namedErrors.get()} " +
              s"maxDisk=${maxDisk.get()} maxOpenFds=${maxFds.get()}",
          )
          taskErrors.get() shouldBe empty
        finally
          engine.close()
          artifactsUnder(dir) shouldBe empty
          MemoryPool.shared.usedBytes shouldBe 0L
      }
    finally deleteTree(root)
    println(
      if failures.get() == 0 then "SPILL_FAULTS PASS" else s"SPILL_FAULTS FAIL ${failures.get()}",
    )
    if failures.get() != 0 then System.exit(1)

  private val maxDisk = new AtomicLong(0L)
  private val maxFds = new AtomicLong(0L)

  private def warmPool(): Unit =
    val engine = ScarletEngine.create(EngineOptions(threads = 1, spill = None))
    try engine.count(Dataset.fromColumns(Vector(Column.int32("x", Array(1))))) shouldBe 1L
    finally engine.close()

  private def writeTable(path: Path, count: Int): Unit =
    val data = Dataset.fromColumns(
      Vector(
        Column.int32("id", Array.tabulate(count)(identity)),
        Column.int32("k", Array.tabulate(count)(i => i % 100)),
        Column.utf8("w", Array.tabulate(count)(i => s"w$i")),
        Column.int64("v", Array.tabulate(count)(i => (i % 97).toLong)),
      ),
    )
    ParquetWriter.write(data, path, rowGroupRows = 2048)

  private def expectedRows(tables: Map[String, Dataset[Row]]): Map[String, List[String]] =
    queries.map { case (name, sql) =>
      name -> render(DuckConformance.query(sql, tables)).sorted
    }.toMap

  private def render(rows: List[Vector[Cell]]): List[String] =
    rows.map(row => row.map(_.toString).mkString("|"))

  private def tinyEngine(dir: Path, maxBytes: Long = 64L << 20, threads: Int = 4): ScarletEngine =
    val property = "scarlet.memory.limit"
    val previous = Option(System.getProperty(property))
    try
      System.setProperty(property, "1m")
      ScarletEngine.create(
        EngineOptions(threads = threads, spill = Some(SpillOptions(maxBytes, dir))),
      )
    finally
      previous match
        case Some(value) => System.setProperty(property, value)
        case None => System.clearProperty(property)

  private def withTinyEngine[A](dir: Path, maxBytes: Long = 64L << 20)(
      body: ScarletEngine => A,
  ): A =
    val engine = tinyEngine(dir, maxBytes)
    try body(engine)
    finally engine.close()

  private def dataset(
      engine: ScarletEngine,
      sql: String,
      input: Map[String, Dataset[Row]],
  ): Dataset[Row] =
    engine.scoped(Sql.run(sql, input)) match
      case QueryResult.Rows(found) => found
      case other => throw new IllegalStateException(s"expected rows, got $other")

  private def measured(
      engine: ScarletEngine,
      sql: String,
      input: Map[String, Dataset[Row]],
      options: QueryOptions = QueryOptions.default,
  ): Measured[Iterable[Row]] =
    val plan = dataset(engine, sql, input)
    engine.scoped(QueryOptions.using(options)(plan.collectMeasured()))

  private def checkQuery(
      engine: ScarletEngine,
      sql: String,
      input: Map[String, Dataset[Row]],
      expected: Map[String, List[String]],
  ): Unit =
    val name = queries.find(_._2 == sql).map(_._1).getOrElse("sort")
    measured(engine, sql, input).result.toList.map(_.cells) match
      case rows => render(rows).sorted shouldBe expected(name)

  private def artifactsUnder(directory: Path): Vector[Path] =
    if !Files.isDirectory(directory) then Vector.empty
    else
      try
        val stream = Files.walk(directory)
        try
          stream.iterator.asScala.filter { path =>
            val name = path.getFileName.toString
            Files.isRegularFile(path) && (name.endsWith(".tmp") || name.endsWith(".spill")) ||
            Files.isDirectory(path) && (name.startsWith("proc-") || name.startsWith(".creating-"))
          }.toVector
        finally stream.close()
      catch case NonFatal(_) => Vector.empty

  private def processFolders(directory: Path): Vector[Path] =
    if !Files.isDirectory(directory) then Vector.empty
    else
      try
        val stream = Files.list(directory)
        try
          stream.iterator.asScala
            .filter(path => path.getFileName.toString.startsWith("proc-"))
            .toVector
        finally stream.close()
      catch case NonFatal(_) => Vector.empty

  private def waitForProcessFolders(directory: Path, wanted: Int, timeoutMs: Long): Unit =
    val until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
    while processFolders(directory).size < wanted && System.nanoTime() < until do Thread.sleep(5L)

  private def directoryBytes(directory: Path): Long =
    if !Files.isDirectory(directory) then 0L
    else
      try
        val stream = Files.walk(directory)
        try
          stream.iterator.asScala.filter(Files.isRegularFile(_)).map(path => Files.size(path)).sum
        finally stream.close()
      catch case NonFatal(_) => 0L

  private def openFds(): Long =
    try
      val bean = ManagementFactory.getOperatingSystemMXBean
      bean.asInstanceOf[com.sun.management.UnixOperatingSystemMXBean].getOpenFileDescriptorCount
    catch case NonFatal(_) => -1L

  private def startChild(mode: String, tablePath: Path, dir: Path): Process =
    new ProcessBuilder(
      javaBin,
      "-XX:-UsePerfData",
      "-cp",
      classes,
      child,
      mode,
      tablePath.toString,
      dir.toString,
    ).redirectErrorStream(true).start()

  private def readUntilReady(process: Process): String =
    val reader = new java.io.BufferedReader(
      new java.io.InputStreamReader(process.getInputStream, StandardCharsets.UTF_8),
    )
    val until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60L)
    var line = reader.readLine()
    var found = ""
    while line != null && found.isEmpty && System.nanoTime() < until do
      if line.contains("READY") || line.contains("CHILD_ERROR") then found = line
      else line = reader.readLine()
    found

  private def deleteTree(path: Path): Unit =
    if Files.isDirectory(path) then
      val stream = Files.walk(path)
      val all =
        try stream.iterator.asScala.toVector.sortBy(_.getNameCount).reverse
        finally stream.close()
      all.foreach(Files.deleteIfExists)
    else Files.deleteIfExists(path)

  private def runCase(failures: AtomicInteger, name: String)(body: => Unit): Unit =
    try
      body
      println(s"PASS $name")
    catch
      case thrown: Throwable =>
        val _ = failures.incrementAndGet()
        println(
          s"FAIL $name: ${thrown.getClass.getName}: ${Option(thrown.getMessage).getOrElse("")}",
        )
