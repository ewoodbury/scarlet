package com.ewoodbury.scarlet.execution

import java.nio.file.attribute.PosixFilePermissions
import java.nio.file.{Files, Path}
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.ScarletEngineAccess
import com.ewoodbury.scarlet.api.{Column, Dataset, ScarletEngine}
import com.ewoodbury.scarlet.columnar.internal.SpillStore
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1583 (H16): spilling when the disk or the query fails, through the public engine and
 * SQL over Parquet. The five shapes are a sort, a group over many keys, a join, a window and a
 * `count(distinct)`. Every failure must end, name the spill folder and a fix, leave no spill file
 * or memory reservation, and leave the engine usable for the next query.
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
    "org.wartremover.warts.Nothing",
  ),
)
final class TestSpillFailures1583 extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val rows = 50000
  private val root = Files.createTempDirectory("scarlet-spill-failures-1583")
  private val tablePath = root.resolve("t.parquet")
  private val bigPath = root.resolve("big.parquet")
  private val queries = Vector(
    "sort" -> "select id, v from t order by v desc, id",
    "group" -> "select k, w, count(*) as n, sum(v) as s from t group by k, w",
    "join" -> "select a.id, b.v from t a join t b on a.id = b.id",
    "window" -> "select id, row_number() over (partition by k order by id) as r from t",
    "distinct" -> "select k, count(distinct w) as n from t group by k",
  )

  private var expected: Map[String, List[Vector[Cell]]] = Map.empty
  private var slowTables: Map[String, Dataset[Row]] = Map.empty
  private var slowSmall: Map[String, Dataset[Row]] = Map.empty

  override def beforeAll(): Unit =
    super.beforeAll()
    ExecutionModuleSupport.initialize()
    warmPool()
    writeTable(tablePath, rows)
    writeTable(bigPath, rows * 5)
    val source = Dataset.fromSource(ParquetReader.source(tablePath))
    val tables = Map("t" -> source)
    expected = queries.map { (name, sql) =>
      name -> DuckConformance.query(sql, tables)
    }.toMap
    slowTables = Map(
      "t" -> Dataset.fromSource(new SlowSource(ParquetReader.source(bigPath), 30L)),
    )
    slowSmall = Map(
      "t" -> Dataset.fromSource(new SlowSource(ParquetReader.source(tablePath), 20L)),
    )

  private final class SlowSource(delegate: TableSource, delayMs: Long) extends TableSource:
    def schema: Vector[ColumnField] = delegate.schema
    override def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      slow(delegate.scan(projection, limit))
    override def scan(
        projection: Option[Seq[String]],
        limit: Option[Long],
        predicate: Option[TablePredicate],
    ): ColumnarCursor =
      slow(delegate.scan(projection, limit, predicate))
    private def slow(inner: ColumnarCursor): ColumnarCursor =
      new ColumnarCursor:
        def hasNext: Boolean = inner.hasNext
        def next(): ColumnarBatch =
          Thread.sleep(delayMs)
          inner.next()
        def close(): Unit = inner.close()

  override def afterAll(): Unit =
    deleteTree(root)
    super.afterAll()

  private def warmPool(): Unit =
    val engine = ScarletEngine.create(EngineOptions(threads = 1, spill = None))
    try
      val table = Dataset.fromColumns(Vector(Column.int32("x", Array(1))))
      engine.count(table) shouldBe 1L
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

  private def tables: Map[String, Dataset[Row]] =
    Map("t" -> Dataset.fromSource(ParquetReader.source(tablePath)))

  private def tinyEngine(dir: Path, maxBytes: Long = 64L << 20): ScarletEngine =
    ScarletEngineAccess(
      EngineConfig.processDefault.copy(
        spillEnabled = true,
        spillBudgetBytes = 1L << 20,
        spillDirectory = dir.toString,
        spillMaxFiles = 1024,
        spillMaxBytes = maxBytes,
        threadPoolSize = 4,
      ),
    )

  /** An engine with a 1 MiB spill budget, so every shape over the fixture writes files. */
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
      case other => fail(s"expected rows for $sql, got $other")

  private def measured(
      engine: ScarletEngine,
      sql: String,
      input: Map[String, Dataset[Row]],
      options: QueryOptions = QueryOptions.default,
  ): Measured[Iterable[Row]] =
    val plan = dataset(engine, sql, input)
    engine.scoped(QueryOptions.using(options)(plan.collectMeasured()))

  private def run(
      engine: ScarletEngine,
      sql: String,
      input: Map[String, Dataset[Row]],
  ): List[Vector[Cell]] =
    measured(engine, sql, input).result.toList.map(_.cells)

  private def render(rows: List[Vector[Cell]]): List[String] =
    rows.map(row => row.map(_.toString).mkString("|"))

  private def check(name: String, rows: List[Vector[Cell]]): Unit =
    val wanted = expected(name)
    withClue(s"$name: ") {
      if name == "sort" then render(rows) shouldBe render(wanted)
      else render(rows).sorted shouldBe render(wanted).sorted
    }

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

  private def deleteTree(path: Path): Unit =
    if Files.isDirectory(path) then
      val stream = Files.walk(path)
      val all =
        try stream.iterator.asScala.toVector.sortBy(_.getNameCount).reverse
        finally stream.close()
      all.foreach(Files.deleteIfExists)
    else Files.deleteIfExists(path)

  private def resourceFailure(thrown: Throwable): Unit =
    thrown shouldBe a[ScarletResourceException]
    thrown.getMessage should include("spill folder")
    thrown.getMessage should include("SpillOptions.directory")
    thrown.getMessage should include("EngineOptions(spill = None)")

  "the five spilling shapes" should "write files and agree with DuckDB" in {
    queries.foreach { (name, sql) =>
      val dir = Files.createTempDirectory(root, s"good-$name-")
      val result = withTinyEngine(dir) { engine =>
        val runResult = measured(engine, sql, tables)
        withClue(name)(runResult.metrics.spillFileCount should be > 0L)
        runResult.result.toList.map(_.cells)
      }
      check(name, result)
      artifactsUnder(dir) shouldBe empty
      MemoryPool.shared.usedBytes shouldBe 0L
      val engine = withTinyEngine(dir) { engine =>
        val next =
          measured(engine, queries.headOption.map(_._2).getOrElse(fail("no query")), tables)
        next.result.toList.map(_.cells)
      }
      check("sort", engine)
    }
  }

  "a bad spill folder" should "fail with a typed resource error naming it and leave the engine usable" in {
    def caseDir(name: String): Path =
      val parent = Files.createTempDirectory(root, s"bad-$name-")
      parent.resolve("spill")

    val fileDir = caseDir("file")
    Files.writeString(fileDir, "not a folder")
    val dangling = caseDir("dangling")
    Files.createSymbolicLink(dangling, dangling.resolveSibling("nowhere"))
    val tooLong = root.resolve("long").resolve("x" * 300)
    val readOnly = caseDir("readonly")
    Files.createDirectories(readOnly)
    Files.setPosixFilePermissions(readOnly, PosixFilePermissions.fromString("r-x------"))

    def assertFails(bad: Path): Unit =
      val sql = queries.headOption.map(_._2).getOrElse(fail("no query"))
      withTinyEngine(bad) { engine =>
        val thrown = intercept[Throwable] { run(engine, sql, tables) }
        resourceFailure(thrown)
        thrown.getMessage should include(bad.toString)
        artifactsUnder(bad) shouldBe empty
        artifactsUnder(root) shouldBe empty
        MemoryPool.shared.usedBytes shouldBe 0L
        // Repair the folder where possible: the same engine must then answer correctly.
        if bad == fileDir then
          Files.delete(fileDir)
          Files.createDirectories(fileDir)
          check("sort", run(engine, sql, tables))
        else if bad == dangling then
          Files.delete(dangling)
          Files.createDirectories(dangling)
          check("sort", run(engine, sql, tables))
        else if bad == readOnly then
          Files.setPosixFilePermissions(readOnly, PosixFilePermissions.fromString("rwx------"))
          check("sort", run(engine, sql, tables))
        else
          val good = Files.createTempDirectory(root, "replacement-")
          check("sort", withTinyEngine(good)(other => run(other, sql, tables)))
      }

    Vector(fileDir, dangling, readOnly).foreach(assertFails)
    Vector(tooLong).foreach { bad =>
      withTinyEngine(bad) { engine =>
        val sql = queries.headOption.map(_._2).getOrElse(fail("no query"))
        val thrown = intercept[Throwable] { run(engine, sql, tables) }
        resourceFailure(thrown)
        thrown.getMessage should include("x" * 20)
        artifactsUnder(root) shouldBe empty
        MemoryPool.shared.usedBytes shouldBe 0L
      }
    }
  }

  it should "report a removed folder while a query writes" in {
    val dir = Files.createTempDirectory(root, "removed-write-")
    val tablesBig = slowTables
    val sql = queries.headOption.map(_._2).getOrElse(fail("no query"))
    val removed = new AtomicBoolean(false)
    val done = new AtomicBoolean(false)
    val watching = new CountDownLatch(1)
    val error = new AtomicReference[Option[Throwable]](None)
    val watcher = new Thread(() =>
      watching.countDown()
      while !done.get() && !removed.get() do
        if artifactsUnder(dir).nonEmpty then
          var tries = 0
          while Files.exists(dir) && tries < 50 do
            try deleteTree(dir)
            catch case _: java.io.IOException => ()
            if Files.exists(dir) then Thread.sleep(1)
            tries += 1
          removed.set(true)
        else Thread.onSpinWait(),
    )
    val worker = new Thread(() =>
      try
        withTinyEngine(dir) { engine =>
          val _ = run(engine, sql, tablesBig)
        }
      catch case thrown: Throwable => error.set(Some(thrown))
      finally done.set(true),
    )
    watcher.start()
    watching.await(5L, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    worker.start()
    worker.join(60000L)
    watcher.join(5000L)
    worker.isAlive shouldBe false
    withClue(s"removed=${removed.get()} error=${error.get()} artifacts=${artifactsUnder(dir)}") {
      removed.get() shouldBe true
    }
    error.get() shouldBe defined
    resourceFailure(error.get().get)
    artifactsUnder(dir) shouldBe empty
    MemoryPool.shared.usedBytes shouldBe 0L
  }

  it should "report a missing spill file while reading it" in {
    val dir = Files.createTempDirectory(root, "missing-read-")
    try
      val reader = SpillStore.open(dir)
      try
        val file = reader.write(
          Vector(
            new com.ewoodbury.scarlet.columnar.internal.ColumnBatch(
              Vector(com.ewoodbury.scarlet.columnar.internal.LogicalType.Int32),
              Vector(
                com.ewoodbury.scarlet.columnar.internal.Int32Column
                  .of(
                    Array(1, 2, 3),
                    com.ewoodbury.scarlet.columnar.internal.Validity.allValid(3),
                    3,
                  ),
              ),
              3,
            ),
          ),
        )
        Files.delete(file.location)
        val thrown = intercept[Throwable] { file.read() }
        thrown shouldBe a[ScarletResourceException]
        thrown shouldBe a[IllegalArgumentException]
        thrown.getMessage should include("missing")
        thrown.getMessage should include("spill folder")
        val iterator = intercept[Throwable] { file.batches() }
        iterator shouldBe a[ScarletResourceException]
      finally reader.close()
    finally deleteTree(dir)
    MemoryPool.shared.usedBytes shouldBe 0L
  }

  it should "sweep a leftover creating folder whose lock is free" in {
    val dir = Files.createTempDirectory(root, "creating-sweep-")
    val leftover = Files.createDirectory(dir.resolve(".creating-leftover"))
    val _ = Files.createFile(leftover.resolve(".lock"))
    val store = SpillStore.open(dir)
    store.close()
    Files.exists(leftover) shouldBe false
    artifactsUnder(dir) shouldBe empty
  }

  it should "fail a spilling query when the default folder is read-only, while a non-spilling query still works" in {
    val badTmp = Files.createTempDirectory(root, "bad-tmpdir-")
    Files.setPosixFilePermissions(badTmp, PosixFilePermissions.fromString("r-x------"))
    val tmpProperty = "java.io.tmpdir"
    val oldTmp = Option(System.getProperty(tmpProperty))
    var engine: ScarletEngine = null
    try
      System.setProperty(tmpProperty, badTmp.toString)
      val conf = EngineConfig.processDefault.copy(
        spillEnabled = true,
        spillBudgetBytes = 1L << 20,
        spillDirectory = "",
        spillMaxFiles = 1024,
        spillMaxBytes = 64L << 20,
        threadPoolSize = 4,
      )
      engine = ScarletEngineAccess(conf)
      engine.scoped(Sql.run("select count(*) from t where id < 5", tables)) match
        case QueryResult.Value(Some(count), _) => count shouldBe 5L
        case other => fail(s"expected scalar count, got $other")
      val sql = queries.headOption.map(_._2).getOrElse(fail("no query"))
      val thrown = intercept[Throwable] { run(engine, sql, tables) }
      resourceFailure(thrown)
      thrown.getMessage should include(badTmp.resolve("scarlet-spill").toString)
      SpillStore.listForTest(badTmp) shouldBe empty
      // Restoring the default folder makes a new engine usable again.
      oldTmp match
        case Some(value) => System.setProperty(tmpProperty, value)
        case None => System.clearProperty(tmpProperty)
      withTinyEngine(Files.createTempDirectory(root, "default-fixed-")) { replacement =>
        check("sort", run(replacement, sql, tables))
      }
    finally
      oldTmp match
        case Some(value) => System.setProperty(tmpProperty, value)
        case None => System.clearProperty(tmpProperty)
      if engine != null then engine.close()
      Files.setPosixFilePermissions(badTmp, PosixFilePermissions.fromString("rwx------"))
      deleteTree(badTmp)
      MemoryPool.shared.usedBytes shouldBe 0L
  }

  "cancelling or timing out the five shapes" should "leave no file, reservation or bad next query" in {
    queries.foreach { (name, sql) =>
      val dir = Files.createTempDirectory(root, s"cancel-$name-")
      val bigTables = slowTables
      withTinyEngine(dir) { engine =>
        val token = CancellationToken()
        val plan = dataset(engine, sql, bigTables)
        val started = new AtomicBoolean(false)
        val sawSpill = new AtomicBoolean(false)
        val watching = new CountDownLatch(1)
        val watcher = new Thread(() =>
          watching.countDown()
          // Read the folder once per turn: two reads can miss a spill between them as it ends.
          while !started.get() && !sawSpill.get() do
            sawSpill.set(artifactsUnder(dir).nonEmpty)
          if sawSpill.get() then token.cancel(),
        )
        watcher.start()
        watching.await(5L, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
        val thrown = intercept[Throwable] {
          engine.scoped {
            QueryOptions.using(QueryOptions(cancellation = Some(token))) {
              plan.collect()
            }
          }
        }
        started.set(true)
        watcher.join(5000L)
        thrown shouldBe a[ScarletCancelledException]
        artifactsUnder(dir) shouldBe empty
        MemoryPool.shared.usedBytes shouldBe 0L
        check(
          "sort",
          run(engine, queries.headOption.map(_._2).getOrElse(fail("no query")), tables),
        )
      }
      val timeoutDir = Files.createTempDirectory(root, s"timeout-$name-")
      withTinyEngine(timeoutDir) { engine =>
        val plan = dataset(engine, sql, bigTables)
        val thrown = intercept[Throwable] {
          val _ = engine.scoped(plan.collect(QueryOptions(timeout = Some(1.millis))))
        }
        thrown shouldBe a[java.util.concurrent.TimeoutException]
        artifactsUnder(timeoutDir) shouldBe empty
        MemoryPool.shared.usedBytes shouldBe 0L
        check(
          "sort",
          run(engine, queries.headOption.map(_._2).getOrElse(fail("no query")), tables),
        )
      }
    }
  }

  "closing the engine while a query spills" should "finish the query, leave no file, and refuse later actions" in {
    queries.foreach { (name, sql) =>
      val dir = Files.createTempDirectory(root, s"close-$name-")
      val engine = tinyEngine(dir)
      try
        val plan = dataset(engine, sql, slowSmall)
        val done = new AtomicBoolean(false)
        val closed = new AtomicBoolean(false)
        val sawSpill = new AtomicBoolean(false)
        val watching = new CountDownLatch(1)
        val rows = new AtomicReference[Option[List[Vector[Cell]]]](None)
        val error = new AtomicReference[Option[Throwable]](None)
        val watcher = new Thread(() =>
          watching.countDown()
          // Read the folder once per turn: two reads can miss a spill between them as it ends.
          while !done.get() && !sawSpill.get() do
            sawSpill.set(artifactsUnder(dir).nonEmpty)
          if sawSpill.get() then
            closed.set(true)
            engine.close(),
        )
        val worker = new Thread(() =>
          try
            val found = engine.scoped(plan.collect())
            rows.set(Some(found.toList.map(_.cells)))
          catch case thrown: Throwable => error.set(Some(thrown))
          finally done.set(true),
        )
        watcher.start()
        watching.await(5L, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
        worker.start()
        worker.join(60000L)
        watcher.join(5000L)
        worker.isAlive shouldBe false
        error.get() shouldBe None
        closed.get() shouldBe true
        check(name, rows.get().getOrElse(List.empty))
        artifactsUnder(dir) shouldBe empty
        MemoryPool.shared.usedBytes shouldBe 0L
        val after = intercept[IllegalStateException] {
          val _ = engine.scoped(plan.collect())
        }
        after.getMessage should include("closed")
      finally engine.close()
    }
  }

  "a streamed result closed halfway" should "leave no file or reservation and keep the engine usable" in {
    queries.foreach { (name, sql) =>
      val dir = Files.createTempDirectory(root, s"cursor-$name-")
      withTinyEngine(dir) { engine =>
        val plan = dataset(engine, sql, tables)
        val cursor = engine.openColumns(plan)
        try
          cursor.hasNext shouldBe true
          val _ = cursor.next()
        finally cursor.close()
        cursor.hasNext shouldBe false
        artifactsUnder(dir) shouldBe empty
        MemoryPool.shared.usedBytes shouldBe 0L
        check(
          "sort",
          run(engine, queries.headOption.map(_._2).getOrElse(fail("no query")), tables),
        )
      }
    }
  }
