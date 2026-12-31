package com.ewoodbury.scarlet.parquet

import java.io.ByteArrayOutputStream
import java.nio.file.Files
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * The writer pulls rows from the plan one batch at a time. The source below records how many
 * batches it has given out when the first row group is written, so a writer that collected the
 * whole result first would fail.
 */
final class TestParquetWriterStreams extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(ColumnField("id", ColumnKind.Int32))

  private final class Source(values: Vector[Array[Int]], pulled: AtomicInteger) extends TableSource:
    def schema: Vector[ColumnField] = Vector(ColumnField("id", ColumnKind.Int32))

    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      val remaining = values.iterator.map(rows => ColumnarBatch.ofInt32("id", rows))
      new ColumnarCursor:
        def hasNext: Boolean = remaining.hasNext
        def next(): ColumnarBatch =
          val _ = pulled.incrementAndGet()
          remaining.next()
        def close(): Unit = ()

  private final class WatchingOutput(pulled: AtomicInteger) extends ByteArrayOutputStream:
    private val total = new AtomicInteger(0)
    val pulledAtData = new AtomicReference[Option[Int]](None)

    private def note(length: Int): Unit =
      val before = total.getAndAdd(length)
      if before + length > 4 && pulledAtData.get().isEmpty then
        pulledAtData.compareAndSet(None, Some(pulled.get()))

    override def write(byte: Int): Unit =
      note(1)
      super.write(byte)

    override def write(bytes: Array[Byte], offset: Int, length: Int): Unit =
      note(length)
      super.write(bytes, offset, length)

  "the writer" should "pull a source batch only when it is needed" in {
    val pulled = new AtomicInteger(0)
    val source = new Source(
      Vector(Array(1, 2), Array(3, 4), Array(5, 6)),
      pulled,
    )
    val out = new WatchingOutput(pulled)
    ParquetWriter.write(Dataset.fromSource(source), out, rowGroupRows = 2)
    out.pulledAtData.get() shouldBe Some(1)
    val dir = Files.createTempDirectory("parquet-writer-streams")
    val path = dir.resolve("streamed.parquet")
    try
      Files.write(path, out.toByteArray)
      ParquetReader.read(path, schema).collect().map(_.cells).toVector shouldBe
        Vector(1, 2, 3, 4, 5, 6).map(value => Vector(Cell.Int32(value)))
      pulled.get() shouldBe 3
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)
  }

  "the writer" should "stream a SQL filter and project over a table source" in {
    val pulled = new AtomicInteger(0)
    val source = new Source(
      Vector(Array(1, 2), Array(3, 4), Array(5, 6)),
      pulled,
    )
    val rows = Sql.run(
      "select id from t where id >= 2",
      Map("t" -> Dataset.fromSource(source)),
    ) match
      case QueryResult.Rows(found) => found
      case other => fail(s"expected rows, got $other")
    val out = new WatchingOutput(pulled)
    ParquetWriter.write(rows, out, rowGroupRows = 1)
    out.pulledAtData.get() shouldBe Some(1)
    val dir = Files.createTempDirectory("parquet-writer-sql-stream")
    val path = dir.resolve("sql.parquet")
    try
      Files.write(path, out.toByteArray)
      ParquetReader.read(path, schema).collect().map(_.cells).toVector shouldBe
        Vector(2, 3, 4, 5, 6).map(value => Vector(Cell.Int32(value)))
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)
  }

  "the writer" should "stream a filtered row plan" in {
    val table = Dataset.fromColumns(
      Vector(
        com.ewoodbury.scarlet.api.Column.int32("id", Array(1, 2, 3, 4, 5)),
      ),
    )
    val kept = table.filter(row => row.cells.headOption.contains(Cell.Int32(2)) ||
      row.cells.headOption.contains(Cell.Int32(4)))
    val dir = Files.createTempDirectory("parquet-writer-filtered")
    val path = dir.resolve("kept.parquet")
    try
      ParquetWriter.write(kept, path, rowGroupRows = 1)
      ParquetReader.read(path, schema).collect().map(_.cells).toVector shouldBe
        Vector(Vector(Cell.Int32(2)), Vector(Cell.Int32(4)))
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)
  }
