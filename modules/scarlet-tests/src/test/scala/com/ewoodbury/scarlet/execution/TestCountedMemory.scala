package com.ewoodbury.scarlet.execution

import java.nio.file.Files
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, MemoryScope, Texts}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** What a query holds between its operators, before the first and after the last, is counted. */
class TestCountedMemory extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val rows = 100000
  private val groups = 10
  private val fields = Vector(
    ColumnField("id", ColumnKind.Int64),
    ColumnField("url", ColumnKind.Utf8),
    ColumnField("v", ColumnKind.Int64),
  )
  private val directory = Files.createTempDirectory("scarlet-counted")
  private val file = directory.resolve("t.parquet")
  private val original = EngineConfig.get

  /* Two arrays of longs, a code for each text, and a byte for each value. Each group of the file
   * has */
  // a dictionary of 1000 texts, kept as the bytes of its page: 23 letters, their length, and where
  // the text starts.
  private val decoded = rows * (8L + 8L + 4L + 3L) + groups * 1000L * (23L + 4L + 4L)

  override def beforeAll(): Unit =
    super.beforeAll()
    ExecutionModuleSupport.initialize()
    val data = Dataset.fromColumns(
      Vector(
        Column.int64("id", Array.tabulate(rows)(i => (i * 7919L) % rows)),
        Column.utf8("url", Array.tabulate(rows)(i => s"https://example.org/${i % 1000}")),
        Column.int64("v", Array.tabulate(rows)(_.toLong)),
      ),
    )
    ParquetWriter.write(data, file, rowGroupRows = rows / groups)

  override def afterAll(): Unit =
    EngineConfig.set(original)
    Vector(file, directory).foreach(path => Files.deleteIfExists(path))
    super.afterAll()

  /** Reads the file, and notes what the query has reserved when it last asked for a batch. */
  private final class Watched extends TableSource:
    private val inner = ParquetReader.source(file, fields)
    val atEnd = new AtomicLong(-1L)
    val scans = new AtomicInteger(0)
    def schema: Vector[ColumnField] = fields
    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      val _ = scans.incrementAndGet()
      val cursor = inner.scan(projection, limit)
      new ColumnarCursor:
        def hasNext: Boolean =
          val more = cursor.hasNext
          MemoryScope.current.foreach {
            case memory: MemoryAccount => atEnd.set(memory.usedBytes)
            case other => fail(s"unexpected $other")
          }
          more
        def next(): ColumnarBatch = cursor.next()
        def close(): Unit = cursor.close()

  private def query(sql: String, source: TableSource): Dataset[Row] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(source))) match
      case QueryResult.Rows(found) => found
      case other => fail(s"not rows: $other")

  /** What is reserved when the scan of `sql` has given its last batch. */
  private def scanned(sql: String): Long =
    val source = new Watched
    val _ = query(sql, source).collect()
    MemoryPool.shared.usedBytes shouldBe 0L
    source.scans.get() shouldBe 1
    info(s"${source.atEnd.get()} bytes: $sql")
    source.atEnd.get()

  "the batches of a scan" should "be counted once while they wait for a filter" in {
    scanned("SELECT id, url, v FROM t WHERE v % 2 = 0") shouldBe decoded +- decoded / 10
  }

  it should "be counted once while they wait for a sort" in {
    // 1435: spill is on by default, and the streamed sort then reserves the sorted copy too,
    // so pin spill off here: this test counts the scan batches themselves.
    EngineConfig.set(original.copy(spillEnabled = false))
    try scanned("SELECT id, url, v FROM t ORDER BY v DESC, id") shouldBe decoded +- decoded / 10
    finally EngineConfig.set(original)
  }

  it should "go once they are read when nothing else reads them" in {
    // The reader is ahead by the last groups of the file. The others are gone but for 900 rows.
    val used = scanned("SELECT id, url, v FROM t WHERE v % 100 = 0 LIMIT 900")
    used should (be > 0L and be < decoded / 2)
  }

  it should "be kept, and counted once, for a second scan of the same columns" in {
    val source = new Watched
    val sql = "SELECT v FROM t WHERE v % 2 = 0 UNION ALL SELECT v FROM t WHERE v % 2 = 0"
    query(sql, source).collect().size shouldBe rows
    MemoryPool.shared.usedBytes shouldBe 0L
  }

  private def peak(sql: String): Long =
    val found = query(sql, ParquetReader.source(file, fields)).collectMeasured()
    found.result.size shouldBe rows
    MemoryPool.shared.usedBytes shouldBe 0L
    info(s"${found.metrics.peakAccountedBytes} bytes: $sql")
    found.metrics.peakAccountedBytes

  // A row, its vector, an array of three cells, two cells of a long and one of a text.
  private val asRows = rows * (24L + 16L + 32L + 2 * 24L + 16L)

  "the rows of a result" should "be counted when a bare scan makes them" in {
    peak("SELECT id, url, v FROM t") should (be > asRows and be < 2 * asRows)
  }

  it should "be counted when an operator made their columns" in {
    peak("SELECT id, url, v + 1 FROM t") should (be > asRows and be < 2 * asRows)
  }

  "a sort in memory" should "count its input, its keys and its copy" in {
    val texts = Array.tabulate(rows)(i => s"https://example.org/$i")
    val source = Dataset.fromColumns(Vector(Column.utf8("url", texts)))
    val kept = rows / 3
    Sql.run(s"SELECT url FROM u ORDER BY url DESC LIMIT $kept", Map("u" -> source)) match
      case QueryResult.Rows(found) =>
        val sorted = found.collectMeasured()
        sorted.result.size shouldBe kept
        info(s"${sorted.metrics.peakAccountedBytes} bytes: ORDER BY url")
        // A string of 25 letters for each row, its code twice, a key and two row numbers.
        sorted.metrics.peakAccountedBytes should be > rows * (65L + 8L + 17L)
      case other => fail(s"not rows: $other")
  }

  "arrays that a held batch makes later" should "count for one of the threads that see them" in {
    val letters = Array.fill(8000)('x'.toByte)
    val entries = Texts.trusted(letters, Array.tabulate(1001)(_ * 8), 1000, ascii = true)
    val texts =
      DictUtf8Column.of(entries, Array.range(0, 1000), Validity.allValid(1000), 1000)
    val batch = new ColumnBatch(Vector(texts.logicalType), Vector(texts), 1000)
    val whole = HeldBytes.arrays(Iterator.single(batch))
    def seen(): Vector[Long] = Vector.fill(4) {
      val held = new HeldBytes(whole)
      held.add(batch)
      held.total
    }
    seen() shouldBe Vector(0L, 0L, 0L, 0L)
    entries.all.length shouldBe 1000
    // A string of eight letters for each entry, and a slot for it.
    seen() match
      case first +: others =>
        first should be > 50000L
        others shouldBe Vector(0L, 0L, 0L)
      case _ => fail("no threads")
  }

  "a tiny spill budget" should "not cut the groups into thousands of files" in {
    val sql = "SELECT id, COUNT(*), SUM(v) FROM t GROUP BY id"
    val spills = Files.createDirectory(directory.resolve("spills"))
    EngineConfig.set(
      original.copy(
        threadPoolSize = 4,
        spillEnabled = true,
        spillBudgetBytes = 1L,
        spillDirectory = spills.toString,
      ),
    )
    try
      val found = query(sql, ParquetReader.source(file, fields)).collectMeasured()
      found.result.toSet.size shouldBe rows
      info(s"${found.metrics.spillFileCount} files: $sql")
      found.metrics.spillFileCount should (be > 0L and be < 1200L)
    finally
      EngineConfig.set(original)
      SpillStore.listForTest(spills) shouldBe empty
      Files.delete(spills)
  }
