package com.ewoodbury.scarlet.parquet

import java.io.RandomAccessFile
import java.nio.file.{Files, Path}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{MemoryScope, Reservation, WideArrays}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.*
import com.ewoodbury.scarlet.support.CountingMemory

/** What a reader reserves for the row group that it decodes, until it hands the group over. */
class TestDecodeBytes extends AnyFlatSpec with Matchers:

  private val rows = 20000

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int64),
    ColumnField("text", ColumnKind.Utf8),
    ColumnField("few", ColumnKind.Utf8),
    ColumnField("gaps", ColumnKind.Int32),
  )

  private def withFile[A](body: Path => A): A =
    ExecutionModuleSupport.initialize()
    val path = Files.createTempFile("scarlet-decode-bytes", ".parquet")
    try
      ParquetWriter.write(
        Dataset.fromColumns(
          Vector(
            Column.int64("id", Array.tabulate(rows)(_.toLong * 7919L)),
            Column.utf8("text", Array.tabulate(rows)(i => s"a text that no other row has: $i")),
            Column.utf8("few", Array.tabulate(rows)(i => s"few ${i % 9}")),
            Column.nullableInt32(
              "gaps",
              Array.tabulate(rows)(identity),
              Array.tabulate(rows)(_ % 5 != 0),
            ),
          ),
        ),
        path,
        rowGroupRows = rows,
      )
      body(path)
    finally Files.deleteIfExists(path)

  /** Decodes the only row group with `memory`, and gives its size and what is held after it. */
  private def decode(
      path: Path,
      memory: CountingMemory,
      predicate: Option[TablePredicate] = None,
  ): (Long, Long) =
    MemoryScope.using(Some(memory)) {
      val file = new RandomAccessFile(path.toFile, "r")
      val reader = new ParquetFileReader(path, file, ParquetMeta.readFooter(file))
      try
        val batch = ParquetGroupDecode
          .batchFor(reader, 0, schema, schema.indices.toVector, predicate)
          .getOrElse(fail("no rows"))
        (WideArrays.bytes(batch), reader.building.bytes)
      finally reader.close()
    }

  "a row group" should "be reserved while it is decoded, and handed over at the end" in {
    withFile { path =>
      val memory = new CountingMemory()
      val (size, after) = decode(path, memory)
      after shouldBe 0L
      memory.most should be > size * 9L / 10L
      memory.used shouldBe 0L
    }
  }

  it should "be reserved when a predicate picks its rows" in {
    withFile { path =>
      val memory = new CountingMemory()
      val predicate = TablePredicate.Compare("gaps", TableCompareOp.Lt, Cell.Int32(rows / 2))
      val (size, after) = decode(path, memory, Some(predicate))
      after shouldBe 0L
      memory.most should be > size
      memory.used shouldBe 0L
    }
  }

  it should "be refused at any point, with nothing left reserved" in {
    withFile { path =>
      val whole = new CountingMemory()
      val _ = decode(path, whole)
      (1 to 9).foreach { tenths =>
        val memory = new CountingMemory(whole.most * tenths / 10L)
        val _ = the[MemoryLimitExceededException] thrownBy decode(path, memory)
        memory.used shouldBe 0L
      }
      val _ = decode(path, new CountingMemory(whole.most))
    }
  }

  "a buffer of times or wide decimals" should "reserve its arrays as it grows" in {
    def leaf(physical: Int, length: Option[Int]): LeafSchema =
      LeafSchema("c", physical, true, length, None, None, None, None, None)
    Vector[(ColumnKind, LeafSchema)](
      ColumnKind.Time -> leaf(ParquetFormat.TypeInt64, None),
      ColumnKind.Decimal(38, 4) -> leaf(ParquetFormat.TypeFixed, Some(16)),
    ).foreach { (kind, form) =>
      val memory = new CountingMemory()
      val held = new Reservation(Some(memory))
      val buffer = ColumnBuffer.of(ColumnField("c", kind), form, 16, held)
      (0 until rows).foreach { row =>
        buffer match
          case times: TimeBuffer => times.addMicros(row.toLong)
          case wides: WideDecimalBuffer => wides.add(row.toLong, row.toLong)
          case other => fail(s"$kind has ${other.getClass}")
      }
      val made = WideArrays.bytes(Vector(buffer.input))
      withClue(s"$kind: ") {
        // The arrays double, so they are at most twice as long as the column.
        held.bytes should (be >= made and be <= made * 2L)
      }
      held.close()
      memory.used shouldBe 0L
    }
  }

  "the sequential read" should "hold a batch until it is taken" in {
    withFile { path =>
      val memory = new CountingMemory()
      MemoryScope.using(Some(memory)) {
        val batches = ParquetReaderInternal.openBatches(path, schema, None)
        try
          batches.hasNext shouldBe true
          val waiting = memory.used
          waiting should be >= WideArrays.bytes(batches.next())
          memory.used should be < waiting
        finally batches.close()
      }
      memory.used shouldBe 0L
    }
  }
