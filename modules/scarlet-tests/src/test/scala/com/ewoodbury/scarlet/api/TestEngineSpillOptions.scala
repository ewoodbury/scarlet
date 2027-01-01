package com.ewoodbury.scarlet.api

import java.nio.file.attribute.FileTime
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
import com.ewoodbury.scarlet.core.internal.{
  EngineConfig,
  EngineOptionsAccess,
  SpillLimitExceededException,
}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Public EngineOptions and SpillOptions: the default engine has four threads with spilling on
 * under one shared per-engine cap, a SpillOptions installs that cap and directory, the cap holds
 * across two stores at once and refuses cleanly with no files left, and the directory is made when
 * missing.
 */
class TestEngineSpillOptions extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  override def afterEach(): Unit =
    EngineConfig.set(originalConf)
    ()

  "EngineOptions defaults" should "keep four threads and turn spilling on" in {
    // 1435: spill is on by default, under one shared cap a quarter of the temp directory's
    // free space, between 256 MiB and 8 GiB.
    val engine = ScarletEngine.create()
    try
      val conf = ScarletEngineAccess.conf(engine)
      conf.threadPoolSize shouldBe 4
      conf.spillEnabled shouldBe true
      conf.spillBudget.map(_.maxBytes) shouldBe defined
      conf.spillBudget.get.maxBytes should be >= (256L * 1024L * 1024L)
      conf.spillBudget.get.maxBytes should be <= (8L * 1024L * 1024L * 1024L)
      val defaultOptions = EngineOptions()
      defaultOptions.threads shouldBe 4
      defaultOptions.spill shouldBe defined
      defaultOptions.spill.get.directory shouldBe
        Path.of(System.getProperty("java.io.tmpdir"), "scarlet-spill")
    finally engine.close()
  }

  it should "turn spilling off when spill is None" in {
    val conf = EngineOptionsAccess.config(EngineOptions(spill = None))
    conf.spillEnabled shouldBe false
    conf.spillBudget.isEmpty shouldBe true
  }

  "a query without an engine" should "use the shared cap and spill only when memory is short" in {
    // Another suite may have set the configuration of this process.
    val conf = EngineConfig.processDefault
    conf.spillEnabled shouldBe true
    conf.spillBudget shouldBe defined
    conf.spillBudgetBytes shouldBe ScarletEngineAccess
      .conf(ScarletEngine.create())
      .spillBudgetBytes
  }

  "scarlet.spill=false" should "turn off the default, and keep a spill folder that was named" in {
    val before = Option(System.getProperty("scarlet.spill"))
    try
      System.setProperty("scarlet.spill", "false")
      EngineOptions().spill.isEmpty shouldBe true
      EngineOptions(threads = 2).spill.isEmpty shouldBe true
      com.ewoodbury.scarlet.javaapi.EngineOptions.builder().build()
      EngineOptionsAccess.config(EngineOptions()).spillEnabled shouldBe false
      EngineOptions(spill = Some(SpillOptions(1L << 20))).spill shouldBe defined
      System.setProperty("scarlet.spill", "maybe")
      (the[IllegalArgumentException] thrownBy EngineOptions()).getMessage should include(
        "scarlet.spill must be true or false",
      )
    finally
      val _ =
        before.fold(System.clearProperty("scarlet.spill"))(System.setProperty("scarlet.spill", _))
  }

  "EngineOptions" should "validate threads and spill arguments" in {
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
      // A query spills when it holds half of the memory pool, which is half of the heap here.
      conf.spillBudgetBytes shouldBe Runtime.getRuntime.maxMemory / 4L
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
        catch case NonFatal(thrown) => failure.set(Some(thrown)),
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
    val conf = EngineOptionsAccess
      .config(options)
      .copy(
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
    val conf = EngineOptionsAccess
      .config(options)
      .copy(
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

  "a store" should "leave the folder that another process is making, and take an old one" in {
    val dir = Files.createTempDirectory("scarlet-engine-creating")
    try
      val fresh = Files.createDirectory(dir.resolve(".creating-fresh"))
      val old = Files.createDirectory(dir.resolve(".creating-old"))
      val _ = Files.setLastModifiedTime(
        old,
        FileTime.fromMillis(System.currentTimeMillis() - 2L * 60L * 60L * 1000L),
      )
      SpillStore.open(dir).close()
      Files.exists(fresh) shouldBe true
      Files.exists(old) shouldBe false
    finally deleteTree(dir)
  }

  it should "close when its folder cannot be emptied, and the next process sweeps that" in {
    val dir = Files.createTempDirectory("scarlet-engine-leftover")
    try
      val store = SpillStore.open(dir)
      val own = SpillStore.listForTest(dir)
      own shouldBe Vector.empty[Path]
      val folder = onlyFolder(dir)
      val _ = Files.createFile(folder.resolve("left.tmp"))
      store.close()
      Files.exists(folder) shouldBe true
      // The same folder as another process would have left it.
      val dead = Files.move(folder, dir.resolve("proc-999999999-dead"))
      SpillStore.open(dir).close()
      Files.exists(dead) shouldBe false
    finally deleteTree(dir)
  }

  it should "use one folder for a directory and a link to it" in {
    val root = Files.createTempDirectory("scarlet-engine-link")
    try
      val dir = Files.createDirectory(root.resolve("real"))
      val link = Files.createSymbolicLink(root.resolve("link"), dir)
      val first = SpillStore.open(dir)
      val second = SpillStore.open(link)
      val _ = onlyFolder(dir)
      first.close()
      val _ = second.write(Vector(intBatch(Seq(1))))
      second.close()
      entries(dir) shouldBe 0L
      val _ = Files.delete(link)
    finally deleteTree(root)
  }

  "a writer that finishes at the cap" should "keep its room and give all of it back" in {
    val dir = Files.createTempDirectory("scarlet-engine-writer-cap")
    val batch = intBatch(Seq(1, 2, 3))
    def written(store: SpillStore): Long =
      val writer = store.openWriter(batch.schema)
      writer.write(batch)
      writer.finish().map(_.size).getOrElse(0L)
    try
      val probe = SpillStore.open(dir)
      val size =
        try written(probe)
        finally probe.close()
      val exact = EngineOptionsAccess.config(EngineOptions(spill = Some(SpillOptions(size, dir))))
      SpillStore.withSpill(exact)(store => written(store) shouldBe size)
      exact.spillBudget.map(_.usedBytes) shouldBe Some(0L)
      val tight =
        EngineOptionsAccess.config(EngineOptions(spill = Some(SpillOptions(size - 1L, dir))))
      val _ = intercept[SpillLimitExceededException](SpillStore.withSpill(tight)(written))
      tight.spillBudget.map(_.usedBytes) shouldBe Some(0L)
      entries(dir) shouldBe 0L
    finally deleteTree(dir)
  }

  private def onlyFolder(directory: Path): Path =
    val stream = Files.list(directory)
    try
      val found = stream.toArray.toVector.collect { case path: Path => path }
      found.size shouldBe 1
      found.headOption.getOrElse(fail("no process folder"))
    finally stream.close()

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
    thrown.isInstanceOf[ScarletResourceException] || thrown
      .isInstanceOf[SpillLimitExceededException] ||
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
