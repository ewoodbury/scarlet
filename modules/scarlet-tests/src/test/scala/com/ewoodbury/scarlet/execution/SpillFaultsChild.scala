package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

import scala.jdk.CollectionConverters.*

import com.ewoodbury.scarlet.api.{Dataset, ScarletEngine}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Child JVM entry points for `SpillFaults`: a real second process that spills and is killed, or
 * writes on a full disk, or runs with `-Dscarlet.spill=false`. Only public API calls are used.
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
  ),
)
object SpillFaultsChild:

  private val queries = Vector(
    "sort" -> "select id, v from t order by v desc, id",
    "group" -> "select k, w, count(*) as n, sum(v) as s from t group by k, w",
    "join" -> "select a.id, b.v from t a join t b on a.id = b.id",
    "window" -> "select id, row_number() over (partition by k order by id) as r from t",
    "distinct" -> "select k, count(distinct w) as n from t group by k",
  )

  def main(args: Array[String]): Unit =
    ExecutionModuleSupport.initialize()
    args.toList match
      case List("hold", tablePath, spillDir) =>
        hold(Path.of(tablePath), Path.of(spillDir), exit = false)
      case List("exit", tablePath, spillDir) =>
        hold(Path.of(tablePath), Path.of(spillDir), exit = true)
      case List("full-disk", tablePath, spillDir) =>
        fullDisk(Path.of(tablePath), Path.of(spillDir))
      case List("spill-off", tablePath) => spillOff(Path.of(tablePath))
      case _ =>
        System.err.println(
          "usage: SpillFaultsChild hold|exit|full-disk table spillDir | spill-off table",
        )
        System.exit(2)

  private def engine(dir: Path, budgetProperty: String = "1m"): ScarletEngine =
    val property = "scarlet.memory.limit"
    val previous = Option(System.getProperty(property))
    try
      System.setProperty(property, budgetProperty)
      ScarletEngine.create(
        EngineOptions(threads = 2, spill = Some(SpillOptions(64L << 20, dir))),
      )
    finally
      previous match
        case Some(value) => System.setProperty(property, value)
        case None => System.clearProperty(property)

  private def tables(path: Path): Map[String, Dataset[Row]] =
    Map("t" -> Dataset.fromSource(ParquetReader.source(path)))

  private def artifactsUnder(directory: Path): Vector[Path] =
    if !Files.isDirectory(directory) then Vector.empty
    else
      val stream = Files.walk(directory)
      try
        stream.iterator.asScala.filter { path =>
          val name = path.getFileName.toString
          Files.isRegularFile(path) && (name.endsWith(".tmp") || name.endsWith(".spill")) ||
          Files.isDirectory(path) && (name.startsWith("proc-") || name.startsWith(".creating-"))
        }.toVector
      finally stream.close()

  private def runQuery(engine: ScarletEngine, sql: String, input: Map[String, Dataset[Row]]): Int =
    val plan = engine.scoped(Sql.run(sql, input)) match
      case QueryResult.Rows(found) => found
      case other => throw new IllegalStateException(s"expected rows, got $other")
    engine.scoped(plan.collect()).size

  private def hold(tablePath: Path, dir: Path, exit: Boolean): Unit =
    val eng = engine(dir)
    val input = tables(tablePath)
    val sql = queries.headOption.map(_._2).getOrElse("select count(*) from t")
    val done = new AtomicBoolean(false)
    val failure = new AtomicReference[Option[Throwable]](None)
    val worker = new Thread(() =>
      try
        val _ = runQuery(eng, sql, input)
      catch case thrown: Throwable => failure.set(Some(thrown))
      finally
        done.set(true)
        eng.close(),
    )
    worker.setDaemon(true)
    worker.start()
    while !done.get() && artifactsUnder(dir).isEmpty do Thread.onSpinWait()
    if artifactsUnder(dir).isEmpty then
      val thrown = failure.get().map(t => s"${t.getClass.getName}: ${t.getMessage}")
      println(s"CHILD_ERROR ${thrown.getOrElse("no spill file appeared")}")
      System.out.flush()
      System.exit(4)
    println("READY")
    System.out.flush()
    if exit then System.exit(0)
    // Keep the JVM alive until the parent kills it.
    while true do Thread.sleep(1000L)

  private def fullDisk(tablePath: Path, dir: Path): Unit =
    val eng = engine(dir)
    val input = tables(tablePath)
    val sql = queries.headOption.map(_._2).getOrElse("select id, v from t order by v desc, id")
    val outcome =
      try
        val rows = runQuery(eng, sql, input)
        s"OK rows=$rows"
      catch case thrown: Throwable => describe(thrown)
      finally eng.close()
    println(s"CHILD_RESULT $outcome")
    System.out.flush()
    val thrown = outcome.startsWith("ERR")
    val resource = outcome.contains("resource=true")
    if resource then System.exit(0)
    else if thrown then System.exit(1)
    else System.exit(3)

  private def spillOff(tablePath: Path): Unit =
    val input = tables(tablePath)
    val defaultDir = Path.of(System.getProperty("java.io.tmpdir"), "scarlet-spill")
    val eng = ScarletEngine.create(EngineOptions(threads = 2))
    val outcome =
      try
        val plan = eng.scoped(Sql.run(queries.headOption.map(_._2).getOrElse(""), input)) match
          case QueryResult.Rows(found) => found
          case other => throw new IllegalStateException(s"expected rows, got $other")
        val _ = eng.scoped(plan.collect(QueryOptions(memoryLimitBytes = Some(64L << 10))))
        "OK"
      catch case thrown: Throwable => describe(thrown)
      finally eng.close()
    val exists = Files.exists(defaultDir)
    println(s"CHILD_RESULT $outcome defaultDir=$exists")
    System.out.flush()
    if outcome.contains("MemoryLimitExceededException") && !exists then System.exit(0)
    else System.exit(1)

  private def describe(thrown: Throwable): String =
    val chain = Iterator
      .iterate[Throwable](thrown)(_.getCause)
      .takeWhile(_ != null)
      .toVector
    val resource = chain.exists(_.isInstanceOf[ScarletResourceException])
    val message = Option(thrown.getMessage).getOrElse("").replace('\n', ' ')
    s"ERR class=${thrown.getClass.getName} resource=$resource message=$message"
