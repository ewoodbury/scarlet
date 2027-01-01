package com.ewoodbury.scarlet.api

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.util.control.NonFatal

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.ScarletEngine
import com.ewoodbury.scarlet.api.internal.DatasetPlans.groupByKey
import com.ewoodbury.scarlet.api.internal.{DatasetPlans, ScarletEngineAccess}
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, EngineOptionsAccess, SpillLimitExceededException}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Public EngineOptions and SpillOptions: the default engine stays at four threads with spilling
 * off, a SpillOptions installs one shared per-engine cap and directory, the cap holds across two
 * stores at once and refuses cleanly with no files left, and the directory is made when missing.
 */
class TestEngineSpillOptions extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  override def afterEach(): Unit =
    EngineConfig.set(originalConf)
    ()

  "EngineOptions defaults" should "keep four threads and spilling off" in {
    val engine = ScarletEngine.create()
    try
      val conf = ScarletEngineAccess.conf(engine)
      conf.threadPoolSize shouldBe 4
      conf.spillEnabled shouldBe false
      conf.spillBudget.isEmpty shouldBe true
      conf.spillDirectory shouldBe ""
      val defaultOptions = EngineOptions()
      defaultOptions.threads shouldBe 4
      defaultOptions.spill shouldBe Option.empty[SpillOptions]
    finally engine.close()
  }

  it should "validate threads and spill arguments" in {
    an[IllegalArgumentException] should be thrownBy EngineOptions(threads = 0)
    an[IllegalArgumentException] should be thrownBy EngineOptions(threads = -1)
    an[IllegalArgumentException] should be thrownBy SpillOptions(maxBytes = 0L)
    an[IllegalArgumentException] should be thrownBy SpillOptions(maxBytes = -1L)
    SpillOptions(maxBytes = 1L).directory shouldBe
      Path.of(System.getProperty("java.io.tmpdir"), "scarlet-spill")
  }

  it should "turn spilling on with one shared cap and the given directory" in {
    val dir = Files.createTempDirectory("scarlet-engine-options-dir")
    val options = EngineOptions(
      threads = 3,
      spill = Some(SpillOptions(maxBytes = 1234L, directory = dir)),
    )
    val engine = ScarletEngine.create(options)
    try
      val conf = ScarletEngineAccess.conf(engine)
      conf.threadPoolSize shouldBe 3
      conf.spillEnabled shouldBe true
      conf.spillMaxBytes shouldBe 1234L
      conf.spillDirectory shouldBe dir.toString
      conf.spillBudget.map(_.maxBytes) shouldBe Some(1234L)
    finally
      engine.close()
      deleteIfEmpty(dir)
  }

  "two stores at once" should "share one cap and allow their sum up to the cap" in {
    val dir = Files.createTempDirectory("scarlet-engine-shared-cap")
    val sizeDir = Files.createTempDirectory("scarlet-engine-size")
    val batch = intBatch(Seq(1, 2, 3))
    val size =
      val probe = SpillStore.open(sizeDir)
      try probe.write(Vector(batch)).size
      finally probe.close()
    val options = EngineOptions(
      threads = 2,
      spill = Some(SpillOptions(maxBytes = 2L * size, directory = dir)),
    )
    val conf = EngineOptionsAccess.config(options)
    val started = new CountDownLatch(2)
    val release = new CountDownLatch(1)
    val failure = new AtomicReference[Option[Throwable]](None)
    val threads = (0 until 2).map { _ =>
      new Thread(() =>
        try
          val store = SpillStore.open(conf)
          try
            val _ = store.write(Vector(batch))
            started.countDown()
            val _ = release.await(30L, TimeUnit.SECONDS)
          finally store.close()
        catch case NonFatal(thrown) => failure.set(Some(thrown))
      )
    }
    try
      threads.foreach(_.start())
      withClue("both stores published their file: ") {
        started.await(30L, TimeUnit.SECONDS) shouldBe true
      }
      val files = SpillStore.listForTest(dir)
      files.size shouldBe 2
      files.map(path => Files.size(path)).sum shouldBe 2L * size
      // A third store at the shared cap fails cleanly without leaving a file.
      val extra = SpillStore.open(conf)
      try
        val thrown = intercept[SpillLimitExceededException] {
          val _ = extra.write(Vector(intBatch(Seq(4, 5, 6))))
        }
        thrown.limitBytes shouldBe 2L * size
        thrown.getMessage should include("maxBytes")
        thrown.getMessage should include("SpillOptions.maxBytes")
        SpillStore.listForTest(dir).size shouldBe 2
      finally extra.close()
      release.countDown()
      threads.foreach(_.join(30000L))
      failure.get() shouldBe Option.empty[Throwable]
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      entries(dir) shouldBe 0L
    finally
      release.countDown()
      deleteTree(dir)
      deleteTree(sizeDir)
  }

  "a query over the shared cap" should "fail with a typed error and leave no files" in {
    val root = Files.createTempDirectory("scarlet-engine-full-cap")
    val dir = root.resolve("missing")
    val options = EngineOptions(
      threads = 2,
      spill = Some(SpillOptions(maxBytes = 8L, directory = dir)),
    )
    val conf = EngineOptionsAccess.config(options).copy(
      spillBudgetBytes = GroupByKeySpill.inputRowBytes(4L),
      columnarBatchSize = 4,
      defaultPartitions = 1,
    )
    val engine = ScarletEngineAccess(conf)
    GroupByKeySpill.resetForTest()
    try
      val keys = Array.tabulate(9)(identity)
      val values = Array.tabulate(9)(key => key * 2)
      val grouped = DatasetPlans.ofIntPairs(keys, values, 1).groupByKey
      val thrown = intercept[Throwable](engine.collect(grouped))
      val messages = chainMessages(thrown)
      messages should include("maxBytes")
      messages should include("SpillOptions.maxBytes")
      hasResourceFailure(thrown) shouldBe true
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      entries(dir) shouldBe 0L
    finally
      engine.close()
      GroupByKeySpill.resetForTest()
      deleteTree(root)
  }

  "a spilling engine" should "make its missing directory and clean it after a successful query" in {
    val root = Files.createTempDirectory("scarlet-engine-make-dir")
    val dir = root.resolve("nested").resolve("spill")
    val options = EngineOptions(
      threads = 2,
      spill = Some(SpillOptions(maxBytes = 1L << 20, directory = dir)),
    )
    val conf = EngineOptionsAccess.config(options).copy(
      spillBudgetBytes = GroupByKeySpill.inputRowBytes(4L),
      columnarBatchSize = 4,
      defaultPartitions = 1,
    )
    val engine = ScarletEngineAccess(conf)
    GroupByKeySpill.resetForTest()
    try
      val keys = Array.tabulate(9)(identity)
      val values = Array.tabulate(9)(key => key * 2)
      val grouped = DatasetPlans.ofIntPairs(keys, values, 1).groupByKey
      val rows = engine.collect(grouped).toSeq.map { (key, values) => key -> values.toSeq }
      rows.toMap shouldBe (0 until 9).map(key => key -> Seq(key * 2)).toMap
      GroupByKeySpill.filesWrittenForTest should be > 0L
      Files.isDirectory(dir) shouldBe true
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      entries(dir) shouldBe 0L
    finally
      engine.close()
      GroupByKeySpill.resetForTest()
      deleteTree(root)
  }

  private def intBatch(values: Seq[Int]): ColumnBatch =
    val column = Int32Column.of(values.toArray, Validity.allValid(values.length), values.length)
    new ColumnBatch(Vector(LogicalType.Int32), Vector(column), values.length)

  private def entries(directory: Path): Long =
    if !Files.isDirectory(directory) then 0L
    else
      val stream = Files.list(directory)
      try stream.count()
      finally stream.close()

  private def chainMessages(thrown: Throwable): String =
    val own = Option(thrown.getMessage).getOrElse("")
    Option(thrown.getCause) match
      case Some(cause) => own + "\n" + chainMessages(cause)
      case None => own

  private def hasResourceFailure(thrown: Throwable): Boolean =
    thrown.isInstanceOf[ScarletResourceException] || thrown.isInstanceOf[SpillLimitExceededException] ||
      Option(thrown.getCause).exists(hasResourceFailure)

  private def deleteIfEmpty(directory: Path): Unit =
    val _ = Files.deleteIfExists(directory)

  private def deleteTree(directory: Path): Unit =
    if Files.isDirectory(directory) then
      val stream = Files.list(directory)
      val children =
        try
          val list = new java.util.ArrayList[Path]()
          stream.forEach(path => list.add(path))
          list
        finally stream.close()
      children.forEach(child => deleteTree(child))
    val _ = Files.deleteIfExists(directory)
