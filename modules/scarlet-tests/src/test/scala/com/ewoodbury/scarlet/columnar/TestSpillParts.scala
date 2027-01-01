package com.ewoodbury.scarlet.columnar

import java.nio.file.Files
import java.util.concurrent.{Callable, Executors, TimeUnit}

import scala.jdk.CollectionConverters.*

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.MemoryLimitExceededException
import com.ewoodbury.scarlet.core.internal.MemoryScope
import com.ewoodbury.scarlet.support.CountingMemory

/** Threads that split rows into files share little memory, and no row may be lost or repeated. */
class TestSpillParts extends AnyFlatSpec with Matchers:

  private val Threads = 8
  private val Rows = 6000

  private def batch(seed: Int): ColumnBatch =
    val ids = Array.tabulate(Rows)(_ + seed * Rows)
    val words = Array.tabulate(Rows)(row => s"text ${row + seed * Rows}")
    val all = Validity.allValid(Rows)
    val columns =
      Vector(
        Int32Column.of(ids, all, Rows),
        DictUtf8Column.of(words, ids.indices.toArray, all, Rows),
      )
    new ColumnBatch(Vector(LogicalType.Int32, LogicalType.Utf8Dict), columns, Rows)

  /** The ids and texts that the files hold after every thread added three batches. */
  private def written(memory: CountingMemory): Vector[(Int, String)] =
    val directory = Files.createTempDirectory("scarlet-spill-parts")
    val store = SpillStore.open(directory)
    val pool = Executors.newFixedThreadPool(Threads)
    try
      val parts = new SpillParts(store, Vector(0), 0)
      val tasks = Vector.tabulate(Threads) { thread =>
        new Callable[Unit]:
          def call(): Unit = MemoryScope.using(Some(memory)) {
            (0 until 3).foreach(at => parts.add(batch(thread * 3 + at)))
          }
      }
      pool.invokeAll(tasks.asJava).asScala.foreach { done =>
        try done.get()
        catch case failure: java.util.concurrent.ExecutionException => throw failure.getCause
      }
      for
        file <- parts.finish()
        found <- file.read()
        ids = ColumnHash.int32At(found, 0)
        texts = ColumnKernel.asUtf8(ColumnKernel.columnAt(found, 1), 1)
        row <- 0 until found.length
      yield (ids.values(row), texts.texts(texts.codes(row)))
    finally
      pool.shutdownNow()
      val _ = pool.awaitTermination(10, TimeUnit.SECONDS)
      store.close()
      val _ = Files.deleteIfExists(directory)

  private val wanted = Vector.tabulate(Threads * 3 * Rows)(id => (id, s"text $id"))

  "rows split by many threads" should "all be written once, however little room there is" in {
    val roomy = new CountingMemory
    written(roomy).sorted shouldBe wanted
    roomy.used shouldBe 0L
    val one = new CountingMemory
    MemoryScope.using(Some(one)) {
      val route = SpillParts.byJoinKey(0, 0, keepNulls = false, None)
      val _ = DirectScatter.directPublish(Vector(batch(0)), SpillParts.Width, 1)(route)
    }
    // Room for a few threads, for one, and for only a part of the rows of one.
    Vector(one.most * 3L, one.most, one.most / 4L).foreach { limit =>
      withClue(s"limit $limit: ") {
        val memory = new CountingMemory(limit)
        written(memory).sorted shouldBe wanted
        memory.used shouldBe 0L
      }
    }
  }

  it should "fail when not even a few rows fit" in {
    val memory = new CountingMemory(64L)
    val _ = intercept[MemoryLimitExceededException](written(memory))
    memory.used shouldBe 0L
  }
