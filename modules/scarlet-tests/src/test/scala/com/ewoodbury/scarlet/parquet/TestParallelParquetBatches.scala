package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{ConcurrentHashMap, CountDownLatch, TimeUnit}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{BatchCursor, EngineConfig, WideColumns, WideInput}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{
  ParallelParquetBatches,
  ParquetFiles,
  ParquetReaderInternal,
}

/**
 * Parallel row-group decode: batches arrive in file order with every row, pushed predicates prune
 * and filter identically, a LIMIT closes early without hanging, and close during iteration stops
 * the workers.
 */
class TestParallelParquetBatches extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("score", ColumnKind.Int64),
  )

  private def withTempPath[A](body: Path => A): A =
    val path = Files.createTempFile("scarlet-parallel-batches", ".parquet")
    try body(path)
    finally Files.deleteIfExists(path)

  private def writeFile(path: Path): Unit =
    val ids = (1 to 12).toArray
    val data = Dataset.fromColumns(
      Vector(
        Column.int32("id", ids),
        Column.utf8("name", ids.map(id => s"n$id")),
        Column.int64("score", ids.map(_.toLong * 100L)),
      ),
    )
    ParquetWriter.write(data, path, rowGroupRows = 3)

  private def rowsOf(batches: Iterator[Vector[WideInput]] & AutoCloseable): Vector[Vector[Cell]] =
    try batches.toVector.flatMap(batch => WideColumns(batch).rows.map(_.cells))
    finally batches.close()

  "parallel row-group decode" should "return every row in file order" in {
    withTempPath { path =>
      writeFile(path)
      val rows = rowsOf(ParquetReaderInternal.openBatches(path, schema, None))
      rows.map(_.headOption) shouldBe (1 to 12).map(id => Some(Cell.Int32(id))).toVector
      rows.map(_.lift(1)) shouldBe (1 to 12).map(id => Some(Cell.Utf8(s"n$id"))).toVector
    }
  }

  it should "match the sequential path row for row" in {
    withTempPath { path =>
      writeFile(path)
      val parallel = rowsOf(ParquetReaderInternal.openBatches(path, schema, None))
      val sequential = EngineConfig.withOverride(EngineConfig.get.copy(threadPoolSize = 1)) {
        rowsOf(ParquetReaderInternal.openBatches(path, schema, None))
      }
      parallel shouldBe sequential
    }
  }

  it should "apply a pushed predicate identically" in {
    withTempPath { path =>
      writeFile(path)
      val pushed = TablePredicate.Compare("id", TableCompareOp.Gt, Cell.Int32(5))
      val rows = rowsOf(ParquetReaderInternal.openBatches(path, schema, None, Some(pushed)))
      rows.map(_.headOption) shouldBe (6 to 12).map(id => Some(Cell.Int32(id))).toVector
    }
  }

  it should "stop early on a LIMIT without hanging" in {
    withTempPath { path =>
      writeFile(path)
      val cursor = BatchCursor.fromInputs(
        ParquetReaderInternal.openBatches(path, schema, None),
        Some(4L),
      )
      val count = Iterator.continually(cursor).takeWhile(_.hasNext).map(_.next().length).sum
      count shouldBe 4
      cursor.close()
    }
  }

  it should "refuse reads after close during iteration" in {
    withTempPath { path =>
      writeFile(path)
      val batches = ParquetReaderInternal.openBatches(path, schema, None)
      batches.hasNext shouldBe true
      val _ = batches.next()
      batches.close()
      an[IllegalStateException] shouldBe thrownBy(batches.hasNext)
    }
  }

  private def writeGroups(path: Path, groups: Int): Unit =
    val ids = (1 to groups * 2).toArray
    val data = Dataset.fromColumns(
      Vector(
        Column.int32("id", ids),
        Column.utf8("name", ids.map(id => s"n$id")),
        Column.int64("score", ids.map(_.toLong * 100L)),
      ),
    )
    ParquetWriter.write(data, path, rowGroupRows = 2)

  private def idsOf(batches: Iterator[Vector[WideInput]] & AutoCloseable): Vector[Int] =
    rowsOf(batches).flatMap(_.headOption.collect { case Cell.Int32(id) => id })

  it should "keep decoded and in-flight groups within twice the worker count" in {
    withTempPath { path =>
      writeGroups(path, 16)
      val workers = 2
      val decoded = ConcurrentHashMap.newKeySet[Int]()
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val onDecode = (group: Int, _: Int) =>
        decoded.add(group)
        if group == 0 then
          entered.countDown()
          release.await(30, TimeUnit.SECONDS)
      val batches =
        new ParallelParquetBatches(
          ParquetFiles.declared(path, schema),
          Vector(0, 1, 2),
          None,
          workers,
          onDecode,
        )
      val result = new AtomicReference[Vector[Int]](Vector.empty)
      val error = new AtomicReference[Option[Throwable]](None)
      val consumer = new Thread(() =>
        try result.set(idsOf(batches))
        catch case thrown: Exception => error.set(Some(thrown)),
      )
      consumer.start()
      try
        entered.await(30, TimeUnit.SECONDS) shouldBe true
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1)
        while System.nanoTime() < deadline do
          decoded.size should be <= 2 * workers
          new CountDownLatch(1).await(10, TimeUnit.MILLISECONDS)
        decoded.contains(0) shouldBe true
      finally release.countDown()
      consumer.join(30000)
      consumer.isAlive shouldBe false
      error.get().isEmpty shouldBe true
      result.get() shouldBe (1 to 32).toVector
      decoded.size shouldBe 16
    }
  }

  it should "propagate a decode failure without hanging when later groups finished" in {
    withTempPath { path =>
      writeGroups(path, 16)
      val later = new CountDownLatch(1)
      val onDecode = (group: Int, _: Int) =>
        if group == 3 then later.countDown()
        if group == 1 then
          later.await(30, TimeUnit.SECONDS)
          throw new IllegalArgumentException("decode failed")
      val batches = new ParallelParquetBatches(
        ParquetFiles.declared(path, schema),
        Vector(0, 1, 2),
        None,
        2,
        onDecode,
      )
      val error = new AtomicReference[Option[Throwable]](None)
      val delivered = new AtomicReference[Vector[Int]](Vector.empty)
      val consumer = new Thread(() =>
        try
          @scala.annotation.tailrec
          def drain(seen: Vector[Int]): Vector[Int] =
            delivered.set(seen)
            if !batches.hasNext then seen
            else
              drain(
                seen ++ WideColumns(batches.next()).rows.flatMap(_.cells.headOption.collect {
                  case Cell.Int32(id) => id
                }),
              )
          delivered.set(drain(Vector.empty))
        catch
          case thrown: Exception =>
            error.set(Some(thrown))
        finally batches.close(),
      )
      consumer.start()
      consumer.join(30000)
      consumer.isAlive shouldBe false
      error.get().map(_.getMessage) shouldBe Some("decode failed")
      delivered.get() shouldBe Vector(1, 2)
    }
  }
