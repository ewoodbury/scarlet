package com.ewoodbury.scarlet.parquet

import java.io.RandomAccessFile
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ScanBloom, WideColumns}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.*

/**
 * Pins chunked Parquet decoding (Audit 3 item 1): multi-chunk row groups (> 4096 rows), reused
 * chunk buffers, selection vectors, dictionary-level predicate evaluation across primitive and
 * string kinds, lazy skipping of unread payload columns, and the DecodedChunkConsumer fusion hook.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
class TestParquetChunkDecode extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private def withTempPath[A](body: Path => A): A =
    val path = Files.createTempFile("scarlet-chunk-decode", ".parquet")
    try body(path)
    finally Files.deleteIfExists(path)

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("grp", ColumnKind.Int32),
    ColumnField("amount", ColumnKind.Decimal(12, 2)),
    ColumnField("day", ColumnKind.Date),
    ColumnField("tag", ColumnKind.Utf8),
    ColumnField("payload", ColumnKind.Int64),
  )

  private def writeMultiChunkFile(path: Path, n: Int = 10000): Unit =
    val ids = Array.tabulate(n)(i => i)
    val grps = Array.tabulate(n)(i => i % 25)
    val amounts = Array.tabulate(n)(i => ((i % 100) - 50).toLong * 100L)
    val amtPresent = Array.tabulate(n)(i => i % 17 != 0)
    val days = Array.tabulate(n)(i => 19000 + (i % 60))
    val tags = Array.tabulate(n)(i => if i % 23 == 0 then "" else s"tag_${i % 12}")
    val tagPresent = Array.tabulate(n)(i => i % 23 != 0)
    val payloads = Array.tabulate(n)(i => i.toLong * 10L)
    val data = Dataset.fromColumns(
      Vector(
        Column.int32("id", ids),
        Column.int32("grp", grps),
        Column.nullableDecimal("amount", 12, 2, amounts, amtPresent),
        Column.date("day", days),
        Column.nullableUtf8("tag", tags, tagPresent),
        Column.int64("payload", payloads),
      ),
    )
    // One single 10,000-row row group spans 3 chunks (4096 + 4096 + 1808).
    ParquetWriter.write(data, path, rowGroupRows = n)

  private def readRows(
      path: Path,
      projection: Option[Vector[String]],
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom] = None,
      bloomColumn: Option[String] = None,
      onDecode: (Int, Int) => Unit = (_, _) => (),
  ): Vector[Vector[Cell]] =
    val batches = ParquetReaderInternal.openBatches(
      path,
      schema,
      projection,
      predicate,
      bloom = bloom,
      bloomColumn = bloomColumn,
      onDecode = onDecode,
    )
    try batches.toVector.flatMap(inputs => WideColumns(inputs).rows.map(_.cells))
    finally batches.close()

  "chunked Parquet decode" should "filter multi-chunk row groups with decimal, date, int, and string predicates" in {
    withTempPath { path =>
      writeMultiChunkFile(path)
      val pred = TablePredicate.And(
        TablePredicate.And(
          TablePredicate.Compare("amount", TableCompareOp.Ge, Cell.Decimal(12, 2, 1000L)),
          TablePredicate.Compare("amount", TableCompareOp.Lt, Cell.Decimal(12, 2, 3000L)),
        ),
        TablePredicate.And(
          TablePredicate.Compare("day", TableCompareOp.Ge, Cell.Date(19010)),
          TablePredicate.Compare("tag", TableCompareOp.Like, Cell.Utf8("tag_1%")),
        ),
      )
      val got = readRows(path, Some(Vector("id", "amount", "payload")), Some(pred))
      val expected = (0 until 10000).toVector.collect {
        case i
            if (i % 17 != 0) &&
              (((i % 100) - 50).toLong * 100L >= 1000L) &&
              (((i % 100) - 50).toLong * 100L < 3000L) &&
              (19000 + (i % 60) >= 19010) &&
              (i % 23 != 0) &&
              s"tag_${i % 12}".startsWith("tag_1") =>
          Vector(
            Cell.Int32(i),
            Cell.Decimal(12, 2, ((i % 100) - 50).toLong * 100L),
            Cell.Int64(i.toLong * 10L),
          )
      }
      got shouldBe expected
      got.nonEmpty shouldBe true
    }
  }

  it should "handle IsNull and IsNotNull across multi-chunk row groups" in {
    withTempPath { path =>
      writeMultiChunkFile(path)
      val nullRows = readRows(
        path,
        Some(Vector("id")),
        Some(TablePredicate.IsNull("amount")),
      )
      nullRows shouldBe (0 until 10000)
        .filter(_ % 17 == 0)
        .map(i => Vector(Cell.Int32(i)))
        .toVector
    }
  }

  it should "never decode payload columns when all chunks are eliminated" in {
    withTempPath { path =>
      writeMultiChunkFile(path)
      val payloadDecoded = new AtomicInteger(0)
      val pred = TablePredicate.Compare("grp", TableCompareOp.Eq, Cell.Int32(999))
      val got = readRows(
        path,
        Some(Vector("id", "payload")),
        Some(pred),
        onDecode = (_, leaf) => if leaf == 5 then { val _ = payloadDecoded.incrementAndGet() },
      )
      got shouldBe Vector.empty[Vector[Cell]]
      payloadDecoded.get() shouldBe 0
    }
  }

  it should "apply ScanBloom across multiple chunks" in {
    withTempPath { path =>
      writeMultiChunkFile(path)
      val blocks = new Array[Long](8)
      Array(3L, 7L, 19L).foreach { key =>
        val hash = ScanBloom.mix64(key)
        val block = ScanBloom.blockIndex(hash, blocks.length - 1)
        blocks(block) = blocks(block) | ScanBloom.bitMask(hash)
      }
      val bloom = new ScanBloom(ColumnKind.Int32, blocks)
      val got = readRows(
        path,
        Some(Vector("id", "grp")),
        None,
        bloom = Some(bloom),
        bloomColumn = Some("grp"),
      )
      val expected = (0 until 10000)
        .filter(i => i % 25 == 3 || i % 25 == 7 || i % 25 == 19)
        .map(i => Vector(Cell.Int32(i), Cell.Int32(i % 25)))
        .toVector
      got shouldBe expected
    }
  }

  it should "stream surviving chunks directly to DecodedChunkConsumer without WideInput" in {
    withTempPath { path =>
      writeMultiChunkFile(path)
      val file = new RandomAccessFile(path.toFile, "r")
      val meta = ParquetMeta.readFooter(file)
      val reader = new ParquetFileReader(path, file, meta)
      try
        val pred = TablePredicate.Compare("grp", TableCompareOp.Eq, Cell.Int32(5))
        var chunkCalls = 0
        var sumPayload = 0L
        var keptRows = 0
        val consumer = new DecodedChunkConsumer:
          def onChunk(columns: Array[ReusableChunk], sel: Array[Int], selCount: Int): Unit =
            chunkCalls += 1
            keptRows += selCount
            val payloadCol = columns(0)
            var i = 0
            while i < selCount do
              sumPayload += payloadCol.longs(sel(i))
              i += 1
        ParquetChunkDecode.decodeChunks(
          reader,
          0,
          schema,
          Vector(5),
          Some(pred),
          None,
          None,
          consumer,
        )
        val expected = (0 until 10000).filter(_ % 25 == 5)
        chunkCalls shouldBe 3
        keptRows shouldBe expected.size
        sumPayload shouldBe expected.map(_.toLong * 10L).sum
      finally reader.close()
    }
  }

  it should "selectively decode PLAIN byte-array and dictionary payload columns under sparse bloom filters" in {
    val wideSchema = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("comment", ColumnKind.Utf8),
      ColumnField("tag", ColumnKind.Utf8),
      ColumnField("raw", ColumnKind.Binary),
      ColumnField("qty", ColumnKind.Decimal(12, 2)),
    )
    withTempPath { path =>
      val n = 10000
      val ks = Array.tabulate(n)(identity)
      // Unique long strings force PLAIN TypeByteArray encoding.
      val comments = Array.tabulate(n)(i => s"unique-comment-payload-row-${i}-café")
      // Low-cardinality strings use RleDictionary encoding.
      val tags = Array.tabulate(n)(i => s"TAG_${i % 8}")
      val raws = Array.tabulate(n)(i =>
        BinaryBytes(Array[Byte]((i & 0xff).toByte, ((i >>> 8) & 0xff).toByte)),
      )
      val qtys = Array.tabulate(n)(i => ((i % 50) + 1).toLong * 100L)
      ParquetWriter.write(
        Dataset.fromColumns(
          Vector(
            Column.int32("k", ks),
            Column.utf8("comment", comments),
            Column.utf8("tag", tags),
            Column.binary("raw", raws),
            Column.decimal("qty", 12, 2, qtys),
          ),
        ),
        path,
        rowGroupRows = 10000,
      )
      val wanted = Set(0, 17, 4095, 4096, 5123, 8191, 8192, 9999)
      val blocks = new Array[Long](1024)
      wanted.foreach { key =>
        val hash = ScanBloom.mix64(key.toLong)
        val block = ScanBloom.blockIndex(hash, blocks.length - 1)
        blocks(block) = blocks(block) | ScanBloom.bitMask(hash)
      }
      val bloom = new ScanBloom(ColumnKind.Int32, blocks)
      val file = new RandomAccessFile(path.toFile, "r")
      val meta = ParquetMeta.readFooter(file)
      val reader = new ParquetFileReader(path, file, meta)
      try
        val got = ParquetChunkDecode
          .batchFor(
            reader,
            0,
            wideSchema,
            Vector(0, 1, 2, 3, 4),
            None,
            Some(bloom),
            Some(0),
            Vector.empty,
          )
          .getOrElse(fail("expected surviving rows"))
        val cols = got.map(_.toColumn)
        val rowCount = cols.headOption.fold(0)(_.length)
        val rows = (0 until rowCount).map(r => cols.map(_.cell(r))).toVector
        val expected = wanted.toVector.sorted.map { i =>
          Vector(
            Cell.Int32(i),
            Cell.Utf8(comments(i)),
            Cell.Utf8(tags(i)),
            Cell.Binary(raws(i)),
            Cell.Decimal(12, 2, qtys(i)),
          )
        }
        rows shouldBe expected
      finally reader.close()
    }
  }
