package com.ewoodbury.scarlet.parquet

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicReference

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideColumns
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{
  BloomFilterTestBuilder,
  ParquetReaderInternal,
  Thrift,
  ThriftReader,
}

/**
 * End to end: a file whose footer names split-block bloom filters (written by patching a
 * Scarlet-written file, since DuckDB 2.0.1 writes none) skips a row group only when the
 * predicate value is a definite miss, and keeps it — with correct rows — when the value is
 * present, when the filter is absent, or when the filter header is corrupt.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.SeqApply",
  ),
)
class TestParquetBloomFilter1646 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
  )

  private def writeBase(path: Path): Unit =
    val ids = (1 to 1000).toArray
    val data = Dataset.fromColumns(
      Vector(
        Column.int32("id", ids),
        Column.utf8("name", ids.map(i => s"key_$i")),
      ),
    )
    ParquetWriter.write(data, path, rowGroupRows = 1000)

  private def intFilter(ids: Seq[Int]): Array[Byte] =
    BloomFilterTestBuilder.build(
      ids.map(i => Array(i.toByte, (i >>> 8).toByte, (i >>> 16).toByte, (i >>> 24).toByte)).toVector,
      64,
    )

  private def textFilter(names: Seq[String]): Array[Byte] =
    BloomFilterTestBuilder.build(
      names.map(_.getBytes(StandardCharsets.UTF_8)).toVector,
      64,
    )

  private def standardFilters: Vector[Array[Byte]] =
    Vector(
      intFilter((1 to 1000).toVector),
      textFilter((1 to 1000).map(i => s"key_$i").toVector),
    )

  private def read(path: Path, predicate: TablePredicate): (Vector[Vector[Cell]], Vector[(Int, Int)]) =
    val seen = new AtomicReference[Vector[(Int, Int)]](Vector.empty)
    val batches = ParquetReaderInternal.openBatches(
      path,
      schema,
      Some(Vector("id", "name")),
      Some(predicate),
      onDecode = (group, leaf) => {
        val _ = seen.updateAndGet(found => found :+ (group, leaf))
      },
    )
    val rows =
      try batches.toVector.flatMap(inputs => WideColumns(inputs).rows.map(_.cells))
      finally batches.close()
    (rows, seen.get())

  "a bloom filter" should "skip a group whose min/max keep it but whose filter misses the value" in {
    withTempPath { path =>
      writeBase(path)
      patchWithFilters(path, standardFilters)
      val (rows, decoded) = read(
        path,
        TablePredicate.Compare("id", TableCompareOp.Eq, Cell.Int32(999999)),
      )
      rows shouldBe empty
      decoded shouldBe empty
    }
  }

  "a bloom filter" should "keep the group and return the row when the value is present" in {
    withTempPath { path =>
      writeBase(path)
      patchWithFilters(path, standardFilters)
      val (rows, decoded) = read(
        path,
        TablePredicate.Compare("id", TableCompareOp.Eq, Cell.Int32(42)),
      )
      rows shouldBe Vector(Vector(Cell.Int32(42), Cell.Utf8("key_42")))
      decoded.nonEmpty shouldBe true
    }
  }

  "a bloom filter" should "prune on a text key and on an IN list" in {
    withTempPath { path =>
      writeBase(path)
      patchWithFilters(path, standardFilters)
      val (absent, absentDecoded) = read(
        path,
        TablePredicate.Compare("name", TableCompareOp.Eq, Cell.Utf8("key_999999")),
      )
      absent shouldBe empty
      absentDecoded shouldBe empty
      val (present, _) = read(
        path,
        TablePredicate.Compare("name", TableCompareOp.Eq, Cell.Utf8("key_7")),
      )
      present shouldBe Vector(Vector(Cell.Int32(7), Cell.Utf8("key_7")))
      val (mixed, _) = read(
        path,
        TablePredicate.Or(
          TablePredicate.Compare("id", TableCompareOp.Eq, Cell.Int32(999999)),
          TablePredicate.Compare("id", TableCompareOp.Eq, Cell.Int32(9)),
        ),
      )
      mixed shouldBe Vector(Vector(Cell.Int32(9), Cell.Utf8("key_9")))
      val (allAbsent, allAbsentDecoded) = read(
        path,
        TablePredicate.Or(
          TablePredicate.Compare("id", TableCompareOp.Eq, Cell.Int32(999998)),
          TablePredicate.Compare("id", TableCompareOp.Eq, Cell.Int32(999999)),
        ),
      )
      allAbsent shouldBe empty
      allAbsentDecoded shouldBe empty
    }
  }

  "a corrupt filter header" should "keep the group and return correct rows" in {
    withTempPath { path =>
      writeBase(path)
      val filters = standardFilters.map(f => Array.fill[Byte](f.length)(0))
      patchWithFilters(path, filters)
      val (rows, _) = read(
        path,
        TablePredicate.Compare("id", TableCompareOp.Eq, Cell.Int32(42)),
      )
      rows shouldBe Vector(Vector(Cell.Int32(42), Cell.Utf8("key_42")))
    }
  }

  "many row groups" should "skip every group on a bloom miss and time the saving" in {
    withTempPath { path =>
      val ids = Array.tabulate(5000)(i => (i % 1000) * 2)
      val data = Dataset.fromColumns(
        Vector(
          Column.int32("id", ids),
          Column.utf8("name", ids.map(i => s"key_$i")),
        ),
      )
      ParquetWriter.write(data, path, rowGroupRows = 1000)
      // 999 lies inside every group's min/max (0..1998) but no group holds it.
      val absent = TablePredicate.Compare("id", TableCompareOp.Eq, Cell.Int32(999))
      def timed(p: Path): (Long, Int) =
        val start = System.nanoTime()
        val (rows, decoded) = read(p, absent)
        rows shouldBe empty
        (System.nanoTime() - start) / 1000000L -> decoded.size
      val before = (1 to 3).map(_ => timed(path))
      val filters = Vector.tabulate(10)(i =>
        if i % 2 == 0 then intFilter((0 until 1000).map(j => j * 2).toVector)
        else textFilter((0 until 1000).map(j => s"key_${j * 2}").toVector),
      )
      patchWithFilters(path, filters)
      val after = (1 to 3).map(_ => timed(path))
      println(s"BLOOM-BENCH before ms=${before.map(_._1).mkString(",")} decoded=${before.map(_._2).mkString(",")} after ms=${after.map(_._1).mkString(",")} decoded=${after.map(_._2).mkString(",")}")
      after.forall(_._2 == 0) shouldBe true
      before.forall(_._2 > 0) shouldBe true
    }
  }

  "a file without filters" should "answer from statistics alone" in {
    withTempPath { path =>
      writeBase(path)
      val (rows, _) = read(
        path,
        TablePredicate.Compare("id", TableCompareOp.Eq, Cell.Int32(42)),
      )
      rows shouldBe Vector(Vector(Cell.Int32(42), Cell.Utf8("key_42")))
      val (none, _) = read(
        path,
        TablePredicate.Compare("id", TableCompareOp.Eq, Cell.Int32(999999)),
      )
      none shouldBe empty
    }
  }

  /** Appends `filters` (one per leaf, first row group only) and rewrites the footer to name them. */
  private def patchWithFilters(path: Path, filters: Vector[Array[Byte]]): Unit =
    val original = Files.readAllBytes(path)
    require(
      original(original.length - 4) == 'P'.toByte && original(original.length - 1) == '1'.toByte,
      "not a Parquet file",
    )
    val footerLen = (original(original.length - 8) & 0xff) |
      ((original(original.length - 7) & 0xff) << 8) |
      ((original(original.length - 6) & 0xff) << 16) |
      ((original(original.length - 5) & 0xff) << 24)
    val footerStart = original.length - 8 - footerLen
    val footer = java.util.Arrays.copyOfRange(original, footerStart, footerStart + footerLen)
    val ends = chunkStopPositions(footer)
    require(ends.length == filters.length, s"footer names ${ends.length} chunks, ${filters.length} filters given")
    var offset = footerStart
    val offsets = filters.map { f =>
      val at = offset
      offset += f.length
      at
    }
    var patched = footer
    ends.reverse.zipWithIndex.foreach { case (stop, index) =>
      val realIndex = ends.length - 1 - index
      patched = splice(patched, stop, bloomFields(offsets(realIndex), filters(realIndex).length))
    }
    val out = new ByteArrayOutputStream()
    out.write(original, 0, footerStart)
    filters.foreach(f => out.write(f))
    out.write(patched)
    val length = new Array[Byte](4)
    var rest = patched.length
    var shift = 0
    while shift < 4 do
      length(shift) = (rest & 0xff).toByte
      rest >>>= 8
      shift += 1
    out.write(length)
    out.write("PAR1".getBytes(StandardCharsets.UTF_8))
    Files.write(path, out.toByteArray)

  private def bloomFields(offset: Long, length: Int): Array[Byte] =
    val out = new ByteArrayOutputStream()
    out.write(Thrift.I64)
    Thrift.writeUnsignedVarInt(out, Thrift.zigZag(14))
    Thrift.writeUnsignedVarInt(out, Thrift.zigZag(offset))
    out.write(Thrift.I32)
    Thrift.writeUnsignedVarInt(out, Thrift.zigZag(15))
    Thrift.writeUnsignedVarInt(out, Thrift.zigZag(length.toLong))
    out.toByteArray

  private def splice(bytes: Array[Byte], at: Int, insertion: Array[Byte]): Array[Byte] =
    val out = java.util.Arrays.copyOf(bytes, bytes.length + insertion.length)
    System.arraycopy(bytes, 0, out, 0, at)
    System.arraycopy(insertion, 0, out, at, insertion.length)
    System.arraycopy(bytes, at, out, at + insertion.length, bytes.length - at)
    out

  /** The stop-byte position of every `ColumnMetaData` struct, in row-group then column order. */
  private def chunkStopPositions(footer: Array[Byte]): Vector[Int] =
    val ends = Vector.newBuilder[Int]
    val reader = ThriftReader(footer)
    // `eachField` resets the field-id delta state; restore it after each nested struct
    // so the parent loop's ids still decode correctly.
    def walkStruct(body: Int => Unit): Unit =
      val saved = reader.lastFieldId
      reader.eachField(body)
      reader.restoreFieldId(saved)
    reader.eachField { header =>
      if reader.fieldId(header) == 4 then
        val (groups, kind) = reader.listHeader()
        require(kind == Thrift.StructType, "row_groups must be a list of structs")
        (0 until groups).foreach { _ =>
          walkStruct { groupHeader =>
            if reader.fieldId(groupHeader) == 1 then
              val (columns, columnKind) = reader.listHeader()
              require(columnKind == Thrift.StructType, "columns must be a list of structs")
              (0 until columns).foreach { _ =>
                walkStruct { chunkHeader =>
                  if reader.fieldId(chunkHeader) == 3 then
                    walkStruct { metaHeader => reader.skip(metaHeader & 0x0f) }
                    ends += reader.position - 1
                  else reader.skip(chunkHeader & 0x0f)
                }
              }
            else reader.skip(groupHeader & 0x0f)
          }
        }
      else reader.skip(header & 0x0f)
    }
    ends.result()

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-bloom")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      val _ = Files.deleteIfExists(file)
      val _ = Files.deleteIfExists(dir)
