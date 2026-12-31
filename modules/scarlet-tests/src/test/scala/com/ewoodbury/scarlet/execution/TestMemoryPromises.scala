package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{
  CancellationException,
  ConcurrentLinkedQueue,
  TimeUnit,
  TimeoutException,
}

import scala.annotation.tailrec
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Random, Success, Try}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Whatever stops a query, it gives the right rows or a clear error, and then holds no memory of
 * the pool and no file.
 */
@scala.annotation.nowarn("id=E235") // A thread must report any end to the test.
class TestMemoryPromises extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val MB = 1L << 20
  private val rows = 20000

  private val fields = Vector(
    ColumnField("id", ColumnKind.Int64),
    ColumnField("url", ColumnKind.Utf8),
    ColumnField("v", ColumnKind.Int64),
    ColumnField("hot", ColumnKind.Int64),
    ColumnField("one", ColumnKind.Int32),
    ColumnField("same", ColumnKind.Int64),
  )

  private val original = EngineConfig.get
  private val directory = Files.createTempDirectory("scarlet-promises")
  private val spills = Files.createDirectory(directory.resolve("spills"))
  private val file = directory.resolve("t.parquet")

  private val base = original.copy(threadPoolSize = 4, spillDirectory = spills.toString)
  private val spilling = base.copy(spillEnabled = true, spillBudgetBytes = 128L << 10)

  private val ids = "SELECT id, COUNT(*), SUM(v), MIN(v) FROM t GROUP BY id"
  private val urls = "SELECT url, id, COUNT(*), MAX(v) FROM t GROUP BY url, id"
  private val ordered = "SELECT url, v, id FROM t ORDER BY url DESC, v"
  private val joined =
    "SELECT a.url, COUNT(*), SUM(b.v) FROM t a JOIN t b ON a.v = b.v GROUP BY a.url"
  private val mixed = Vector(
    ids,
    urls,
    ordered,
    joined,
    "SELECT a.v, b.url FROM t a LEFT JOIN t b ON a.id = b.v",
    "SELECT DISTINCT url FROM t WHERE v % 7 <> 1",
    "SELECT v, id FROM t ORDER BY id, v LIMIT 3000",
  )

  override def beforeAll(): Unit =
    super.beforeAll()
    ExecutionModuleSupport.initialize()
    val data = Dataset.fromColumns(
      Vector(
        Column.int64("id", Array.tabulate(rows)(i => (i * 7919L) % 15000L - 6000L)),
        Column.nullableUtf8(
          "url",
          Array.tabulate(rows)(i => s"https://example.org/é/${(i * 31L) % 7000L}"),
          Array.tabulate(rows)(_ % 11 != 0),
        ),
        Column.int64("v", Array.tabulate(rows)(_.toLong)),
        // Nine rows of ten have one key.
        Column.int64("hot", Array.tabulate(rows)(i => if i % 10 == 0 then i.toLong else 7L)),
        Column.int32("one", Array.fill(rows)(1)),
        // All of these have one hash, so no level of a split tells them apart.
        Column.int64("same", Array.tabulate(rows)(i => (i.toLong / 2L << 32) | (i / 2L ^ 99L))),
      ),
    )
    ParquetWriter.write(data, file, rowGroupRows = 5000)

  override def afterAll(): Unit =
    EngineConfig.set(original)
    SpillStore.listForTest(spills).foreach(path => Files.deleteIfExists(path))
    Vector(file, spills, directory).foreach(path => Files.deleteIfExists(path))
    super.afterAll()

  private def under[A](conf: EngineConfig)(body: => A): A =
    EngineConfig.set(conf)
    try body
    finally EngineConfig.set(original)

  private def query(sql: String): Dataset[Row] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(file, fields)))) match
      case QueryResult.Rows(found) => found
      case other => fail(s"not rows: $other")

  /** The rows in their order when the query gives one, else how often each of them comes. */
  private type Answer = (Vector[Row], Map[Row, Int])

  private def answer(sql: String, options: QueryOptions = QueryOptions()): Answer =
    val found = query(sql).collect(options).toVector
    if sql.contains("ORDER BY") then (found, Map.empty[Row, Int])
    else (Vector.empty[Row], found.groupMapReduce(identity)(_ => 1)(_ + _))

  private lazy val wanted: Map[String, Answer] =
    under(base)(mixed.map(sql => sql -> answer(sql)).toMap)

  private def nothingHeld(): Unit =
    SpillStore.listForTest(spills) shouldBe empty
    MemoryPool.shared.usedBytes shouldBe 0L
    MemoryPool.shared.running shouldBe 0

  /** Runs `body` while something else holds all of the pool but `left`. */
  private def withPoolOf[A](left: Long)(body: => A): A =
    val pool = MemoryPool.shared
    val hog = new MemoryAccount(() => 0L, () => false, () => None)
    hog.attach(pool, inside = false, () => ())
    try
      val _ = hog.reserve(pool.capacity - left)
      val result = body
      SpillStore.listForTest(spills) shouldBe empty
      pool.running shouldBe 1
      pool.capacity - pool.usedBytes shouldBe left +- MB
      result
    finally hog.reset()

  private def together(threads: Int)(body: Int => Unit): Vector[Throwable] =
    val failures = new ConcurrentLinkedQueue[Throwable]
    val all = Vector.tabulate(threads) { at =>
      new Thread(() =>
        try body(at)
        catch
          case thrown: Throwable =>
            val _ = failures.add(thrown),
      )
    }
    all.foreach(_.start())
    all.foreach(_.join(60000L))
    all.filter(_.isAlive).flatMap(_.getStackTrace).mkString("\n") shouldBe ""
    failures.asScala.toVector

  Vector(false, true).foreach { spill =>
    s"many queries in a pool too small for all, spill $spill," should
      "each give the right rows or be refused" in {
        val want = wanted
        val done = new ConcurrentLinkedQueue[Boolean]
        val conf = if spill then spilling.copy(spillBudgetBytes = MB) else base
        under(conf) {
          withPoolOf(16L * MB) {
            together(8) { thread =>
              (0 until (if spill then 2 else 6)).foreach { turn =>
                val sql = mixed.lift((thread * 3 + turn) % mixed.size).getOrElse(ids)
                try
                  if answer(sql) != want(sql) then fail(s"wrong rows: $sql")
                  val _ = done.add(true)
                catch
                  case _: MemoryLimitExceededException =>
                    val _ = done.add(false)
              }
            } shouldBe empty
          }
        }
        done.asScala.toVector should contain(true)
        nothingHeld()
      }
  }

  "a query stopped at any moment" should "leave nothing, and the next one works" in {
    val want = wanted
    under(spilling) {
      Vector(ids, urls, ordered, joined).foreach { sql =>
        val began = System.nanoTime()
        answer(sql) shouldBe want(sql)
        val whole = (System.nanoTime() - began) / 1000L
        Vector(1, 3, 5, 8).foreach { step =>
          withClue(s"$sql stopped after $step tenths: ") {
            val limit = math.max(whole * step / 10L, 1L).micros
            Try(answer(sql, QueryOptions(timeout = Some(limit)))) match
              case Success(found) => found shouldBe want(sql)
              case Failure(_: TimeoutException) => ()
              case Failure(other) => fail(s"unclear error $other", other)
            nothingHeld()
          }
        }
        answer(sql) shouldBe want(sql)
      }
    }
  }

  "a query cancelled while it writes" should "stop and delete its files" in under(spilling) {
    Vector(ids, ordered).foreach { sql =>
      val token = new CancellationToken
      val over = new AtomicBoolean(false)
      @tailrec def cancelAtFirstFile(): Unit =
        if SpillStore.listForTest(spills).nonEmpty then token.cancel()
        else if !over.get() then
          Thread.onSpinWait()
          cancelAtFirstFile()
      val watcher = new Thread(() => cancelAtFirstFile())
      watcher.start()
      try
        a[CancellationException] should be thrownBy
          answer(sql, QueryOptions(cancellation = Some(token)))
      finally
        over.set(true)
        watcher.join()
      nothingHeld()
    }
  }

  "a query that waits for the pool" should "stop when it is cancelled or timed out" in {
    under(base) {
      withPoolOf(0L) {
        val began = System.nanoTime()
        a[TimeoutException] should be thrownBy
          answer(ids, QueryOptions(timeout = Some(150.millis)))
        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began) should be < 5000L
      }
      answer(ids) shouldBe wanted(ids)
      nothingHeld()
    }
  }

  "a thread interrupted at any moment" should "get an error or all rows" in {
    val want = wanted
    Vector(base, spilling).foreach { conf =>
      under(conf) {
        Vector(ids, ordered, joined).foreach { sql =>
          val began = System.nanoTime()
          answer(sql) shouldBe want(sql)
          val whole = System.nanoTime() - began
          Vector(0, 2, 5, 8).foreach { step =>
            val caller = Thread.currentThread
            val over = new AtomicBoolean(false)
            val at = System.nanoTime() + whole * step / 10L
            @tailrec def interruptThen(): Unit =
              if !over.get() then
                if System.nanoTime() < at then
                  Thread.onSpinWait()
                  interruptThen()
                else caller.interrupt()
            val other = new Thread(() => interruptThen())
            // The first one is interrupted before it starts.
            if step == 0 then caller.interrupt() else other.start()
            val found =
              try Some(answer(sql))
              catch case _: Exception => None
              finally
                over.set(true)
                @tailrec def ended(): Unit =
                  try other.join()
                  catch case _: InterruptedException => ()
                  if other.isAlive then ended()
                ended()
                // The interrupter may interrupt this thread just before it ends. Clear the
                // interrupt only after the interrupter has finished.
                val _ = Thread.interrupted()
            withClue(s"$sql interrupted after $step tenths: ") {
              found.foreach(_ shouldBe want(sql))
              nothingHeld()
            }
          }
          answer(sql) shouldBe want(sql)
        }
      }
    }
  }

  "a spill directory that cannot be used" should "be named in the error" in {
    val notADirectory = Files.createFile(directory.resolve("file"))
    try
      Vector(notADirectory, notADirectory.resolve("below")).foreach { bad =>
        under(spilling.copy(spillDirectory = bad.toString)) {
          Vector(ids, ordered).foreach { sql =>
            val error = intercept[Exception](answer(sql))
            error.getMessage should include("spill")
            error.getMessage should include(notADirectory.toString)
            nothingHeld()
          }
        }
      }
    finally
      val _ = Files.deleteIfExists(notADirectory)
  }

  "a spill directory that is missing" should "be made" in {
    val missing = directory.resolve("not/yet")
    try
      under(spilling.copy(spillDirectory = missing.toString))(answer(ids)) shouldBe wanted(ids)
      SpillStore.listForTest(missing) shouldBe empty
    finally Vector(missing, directory.resolve("not")).foreach(path => Files.deleteIfExists(path))
  }

  "the caps on files" should "stop the query and name the cap" in {
    Vector(ids, ordered).foreach { sql =>
      under(spilling.copy(spillMaxBytes = 100000L)) {
        intercept[IllegalStateException](answer(sql)).getMessage should include("maxBytes")
      }
      nothingHeld()
      under(spilling.copy(spillMaxFiles = 3)) {
        intercept[IllegalStateException](answer(sql)).getMessage should include("maxFiles")
      }
      nothingHeld()
    }
  }

  "files damaged while a query runs" should "never give wrong rows" in {
    val want = wanted
    under(spilling) {
      Vector(ids, urls, ordered).foreach { sql =>
        val over = new AtomicBoolean(false)
        val random = new Random(7)
        // Cuts files as they show up, a different one each time.
        @tailrec def damage(): Unit =
          val published =
            Try(SpillStore.listForTest(spills)).getOrElse(Vector.empty[Path]).filter {
              _.getFileName.toString.endsWith(".spill")
            }
          random.shuffle(published).headOption.foreach { path =>
            Try {
              val channel = java.nio.channels.FileChannel
                .open(path, java.nio.file.StandardOpenOption.WRITE)
              try channel.truncate(channel.size() / 2L)
              finally channel.close()
            }
          }
          if !over.get() then damage()
        val vandal = new Thread(() => damage())
        vandal.start()
        try
          Try(answer(sql)) match
            case Success(found) => found shouldBe want(sql)
            case Failure(error: MemoryLimitExceededException) => fail("a misleading error", error)
            case Failure(error) => error.getMessage should include("spill")
        finally
          over.set(true)
          vandal.join()
        nothingHeld()
        answer(sql) shouldBe want(sql)
      }
    }
  }

  "a query that needs few rows" should "leave nothing behind" in under(spilling) {
    query("SELECT id FROM t LIMIT 10").collect().size shouldBe 10
    nothingHeld()
    query(s"$ids LIMIT 10").collect().size shouldBe 10
    nothingHeld()
    query(ordered).take(5) shouldBe wanted(ordered)._1.take(5).toList
    nothingHeld()
    val cursor = query(ordered).openColumns()
    cursor.next().rowCount should be > 0
    cursor.close()
    nothingHeld()
  }

  "a count of a query" should "be the number of its rows" in {
    Vector(base, spilling).foreach { conf =>
      under(conf) {
        ("SELECT DISTINCT one FROM t WHERE v > 5" +: mixed).foreach { sql =>
          withClue(s"$sql: ")(query(sql).count() shouldBe query(sql).collect().size.toLong)
          nothingHeld()
        }
      }
    }
  }

  "skewed keys" should "group, sort and join as they do in memory" in {
    val sqls = Vector(
      "SELECT hot, COUNT(*), SUM(v), COUNT(DISTINCT url) FROM t GROUP BY hot",
      "SELECT hot, id, COUNT(*) FROM t GROUP BY hot, id",
      "SELECT one, COUNT(*), MIN(url) FROM t GROUP BY one",
      "SELECT one, url, COUNT(*) FROM t GROUP BY one, url",
      "SELECT hot, v FROM t ORDER BY hot, v",
      "SELECT one, v FROM t ORDER BY one, v DESC",
      "SELECT a.hot, COUNT(*) FROM t a JOIN t b ON a.v = b.hot GROUP BY a.hot",
    )
    val want = under(base)(sqls.map(answer(_)))
    Vector(32L << 10, 256L << 10).foreach { budget =>
      under(spilling.copy(spillBudgetBytes = budget)) {
        sqls.zip(want).foreach { (sql, rows) =>
          withClue(s"$sql with $budget bytes: ")(answer(sql) shouldBe rows)
          nothingHeld()
        }
      }
    }
  }

  "keys that share one hash" should "group as they do apart" in {
    val sql = "SELECT same, COUNT(*), SUM(v) FROM t GROUP BY same"
    val began = System.nanoTime()
    val want = under(base)(answer(sql))
    want._2.size shouldBe rows / 2
    under(spilling)(answer(sql)) shouldBe want
    TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - began) should be < 20L
    nothingHeld()
  }
