package com.ewoodbury.scarlet.parquet

import java.io.ByteArrayOutputStream
import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.parquet.internal.*

/**
 * DELTA_BINARY_PACKED (950): INT32 and INT64 values read from v1 and v2 data pages. Fixtures are
 * built over the module's own Thrift and RLE primitives with a spec encoder, so the page type and
 * encoding are verified from the file metadata and the values against DuckDB. Covers multiple
 * blocks and miniblocks, partial final blocks, nulls including all-null pages, empty pages,
 * wrapping extremes, and refusals for a physical type the encoding cannot carry and for truncated
 * input.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.IterableOps",
  ),
)
class TestParquetDeltaBinary950 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  // ----- decoder unit tests -----

  "the decoder" should "read a hand-computed INT32 section" in {
    // 8 values in blocks of 8: 7, then the deltas -2 -2 -2 1 1 1 1 as 0 0 0 3 3 3 3 above -2.
    val bytes = Array[Byte](0x08, 0x01, 0x08, 0x0e, 0x03, 0x02, 0xc0.toByte, 0x3f)
    ParquetDeltaBinary.decodeInts("test", bytes, 0, 8) shouldBe Array(7, 5, 3, 1, 2, 3, 4, 5)
  }

  "the decoder" should "read a hand-computed INT64 section across blocks" in {
    // Eight deltas of 1 fill the first block, and 991 is alone in the second.
    val bytes =
      Array[Byte](0x08, 0x01, 0x0a, 0x02, 0x02, 0x00, 0xbe.toByte, 0x0f, 0x00)
    ParquetDeltaBinary.decodeLongs("test", bytes, 0, 10) shouldBe
      Array(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 1000L)
  }

  "the decoder" should "round-trip wrapping extremes through the encoder" in {
    val ints = Array(Int.MaxValue, Int.MinValue, 0, -1, Int.MaxValue - 1)
    ParquetDeltaBinary.decodeInts(
      "test",
      encode(ints.map(_.toLong), 8, 1, 32),
      0,
      ints.length,
    ) shouldBe ints
    val longs = Array(Long.MaxValue, Long.MinValue, -1L, 0L, Long.MaxValue - 1L)
    ParquetDeltaBinary.decodeLongs("test", encode(longs, 8, 1, 64), 0, longs.length) shouldBe longs
  }

  "the decoder" should "refuse a truncated section" in {
    val bytes = Array[Byte](0x08, 0x01, 0x03, 0x14, 0x05, 0x03)
    val failure = intercept[IllegalArgumentException] {
      ParquetDeltaBinary.decodeInts("test", bytes, 0, 3)
    }
    failure.getMessage should include("truncated")
  }

  "the decoder" should "refuse a bit width above the physical width" in {
    val bytes = Array[Byte](0x08, 0x01, 0x02, 0x00, 0x00, 0x21)
    val failure = intercept[IllegalArgumentException] {
      ParquetDeltaBinary.decodeInts("test", bytes, 0, 2)
    }
    failure.getMessage should include("bit width 33")
  }

  // ----- DELTA_BINARY_PACKED encoder (test side, per the Parquet specification) -----

  private def wrap(value: Long, width: Int): Long =
    if width == 32 then value.toInt.toLong else value

  private def uleb(out: ByteArrayOutputStream, value: Long): Unit =
    var rest = value
    var done = false
    while !done do
      val piece = (rest & 0x7f).toInt
      rest >>>= 7
      if rest == 0L then
        out.write(piece)
        done = true
      else out.write(piece | 0x80)

  private def zigZag(out: ByteArrayOutputStream, value: Long): Unit =
    uleb(out, (value << 1) ^ (value >> 63))

  private def bitLength(value: Long): Int =
    if value == 0L then 0 else 64 - java.lang.Long.numberOfLeadingZeros(value)

  /** Encodes wrapped `values` (INT32 values as their signed low 32 bits) into a section. */
  private def encode(
      values: Array[Long],
      blockSize: Int,
      numMiniblocks: Int,
      width: Int,
  ): Array[Byte] =
    val out = ByteArrayOutputStream()
    uleb(out, blockSize.toLong)
    uleb(out, numMiniblocks.toLong)
    uleb(out, values.length.toLong)
    zigZag(out, if values.isEmpty then 0L else wrap(values(0), width))
    val deltas = values.indices.drop(1).map(at => wrap(values(at) - values(at - 1), width))
    deltas.grouped(blockSize).foreach { block =>
      val smallest = block.foldLeft(Long.MaxValue)(math.min)
      zigZag(out, smallest)
      val each = blockSize / numMiniblocks
      val packed = Vector.tabulate(numMiniblocks) { at =>
        // The offsets are unsigned, and in 32 bits they wrap like the deltas.
        val offsets = block.slice(at * each, (at + 1) * each).map { delta =>
          if width == 32 then (delta - smallest) & 0xffffffffL else delta - smallest
        }
        (offsets, offsets.map(bitLength).foldLeft(0)(math.max))
      }
      packed.foreach((_, bits) => out.write(bits))
      packed.filter(_._1.nonEmpty).foreach { (offsets, bits) =>
        val bytes = new Array[Byte](each * bits / 8)
        for (offset, slot) <- offsets.zipWithIndex; bit <- 0 until bits do
          if ((offset >>> bit) & 1L) == 1L then
            val at = slot * bits + bit
            bytes(at / 8) = (bytes(at / 8) | (1 << (at % 8))).toByte
        out.write(bytes)
      }
    }
    out.toByteArray

  // ----- v1 fixture builder -----

  private final case class V1Page(numValues: Int, payload: Array[Byte])
  private final case class V1Column(
      name: String,
      physical: Int,
      optional: Boolean,
      pages: Vector[V1Page],
      converted: Option[Int] = None,
  )

  private def levelsPrefix(levels: Array[Int]): Array[Byte] =
    val encoded = Rle.encode(levels, 1)
    val out = ByteArrayOutputStream()
    PlainCodecs.writeLittleEndianInt(out, encoded.length)
    out.write(encoded)
    out.toByteArray

  private def optionalPayload(levels: Array[Int], values: Array[Byte]): Array[Byte] =
    levelsPrefix(levels) ++ values

  private def v1PageHeader(numValues: Int, encoding: Int, payload: Array[Byte]): Array[Byte] =
    val header = ThriftStruct(ByteArrayOutputStream())
    header.intField(1, ParquetFormat.DataPage.toLong)
    header.intField(2, payload.length.toLong)
    header.intField(3, payload.length.toLong)
    header.structField(5) { data =>
      data.intField(1, numValues.toLong)
      data.intField(2, encoding.toLong)
      data.intField(3, ParquetFormat.Rle.toLong)
      data.intField(4, ParquetFormat.Rle.toLong)
    }
    header.stop()
    header.bytes

  private def writeV1File(path: Path, numRows: Long, columns: Vector[V1Column]): Unit =
    val file = ByteArrayOutputStream()
    file.write(Array[Byte]('P', 'A', 'R', '1'))
    val written = columns.map { spec =>
      val dataOffset = file.size().toLong
      var compressed = 0L
      var uncompressed = 0L
      var values = 0L
      spec.pages.foreach { page =>
        val header = v1PageHeader(page.numValues, ParquetFormat.DeltaBinaryPacked, page.payload)
        file.write(header)
        file.write(page.payload)
        compressed += header.length + page.payload.length
        uncompressed += header.length + page.payload.length
        values += page.numValues
      }
      (dataOffset, compressed, uncompressed, values)
    }
    val footer =
      footerOf(numRows, columns.map(c => (c.name, c.physical, c.optional, c.converted)), written)
    file.write(footer)
    PlainCodecs.writeLittleEndianInt(file, footer.length)
    file.write(Array[Byte]('P', 'A', 'R', '1'))
    val _ = Files.write(path, file.toByteArray)

  private def footerOf(
      numRows: Long,
      columns: Vector[(String, Int, Boolean, Option[Int])],
      written: Vector[(Long, Long, Long, Long)],
  ): Array[Byte] =
    val metaOut = ByteArrayOutputStream()
    val meta = ThriftStruct(metaOut)
    meta.intField(1, 1L)
    meta.listHeader(2, columns.length + 1, Thrift.StructType)
    meta.listStruct { root =>
      root.textField(4, "schema")
      root.intField(5, columns.length.toLong)
    }
    columns.foreach { case (name, physical, optional, converted) =>
      meta.listStruct { element =>
        element.intField(1, physical.toLong)
        element.intField(
          3,
          (if optional then ParquetFormat.RepetitionOptional
           else ParquetFormat.RepetitionRequired).toLong,
        )
        element.textField(4, name)
        converted.foreach(c => element.intField(6, c.toLong))
      }
    }
    meta.longField(3, numRows)
    meta.listHeader(4, 1, Thrift.StructType)
    meta.listStruct { rowGroup =>
      rowGroup.listHeader(1, columns.length, Thrift.StructType)
      columns.zip(written).foreach {
        case ((name, physical, _, _), (dataOffset, comp, uncomp, values)) =>
          rowGroup.listStruct { columnChunk =>
            columnChunk.longField(2, dataOffset)
            columnChunk.structField(3) { metaData =>
              metaData.intField(1, physical.toLong)
              metaData.listHeader(2, 3, Thrift.I32)
              metaData.intElement(ParquetFormat.Plain.toLong)
              metaData.intElement(ParquetFormat.Rle.toLong)
              metaData.intElement(ParquetFormat.DeltaBinaryPacked.toLong)
              metaData.listHeader(3, 1, Thrift.Binary)
              metaData.stringElement(name)
              metaData.intField(4, ParquetFormat.Uncompressed.toLong)
              metaData.longField(5, values)
              metaData.longField(6, uncomp)
              metaData.longField(7, comp)
              metaData.longField(9, dataOffset)
            }
          }
      }
      rowGroup.longField(2, written.map(_._2).sum)
      rowGroup.longField(3, numRows)
    }
    meta.textField(6, "scarlet-parquet-delta-binary-packed")
    meta.stop()
    meta.bytes

  // ----- v2 fixture builder -----

  private def v2PageHeader(
      numValues: Int,
      numNulls: Int,
      encoding: Int,
      defLen: Int,
      repLen: Int,
      uncompressedSize: Int,
      compressedSize: Int,
  ): Array[Byte] =
    val header = ThriftStruct(ByteArrayOutputStream())
    header.intField(1, ParquetFormat.DataPageV2.toLong)
    header.intField(2, uncompressedSize.toLong)
    header.intField(3, compressedSize.toLong)
    header.structField(8) { v2 =>
      v2.intField(1, numValues.toLong)
      v2.intField(2, numNulls.toLong)
      v2.intField(3, numValues.toLong)
      v2.intField(4, encoding.toLong)
      v2.intField(5, defLen.toLong)
      v2.intField(6, repLen.toLong)
      v2.boolField(7, false)
    }
    header.stop()
    header.bytes

  private def writeV2File(
      path: Path,
      numRows: Long,
      levels: Array[Int],
      values: Array[Long],
  ): Unit =
    val file = ByteArrayOutputStream()
    file.write(Array[Byte]('P', 'A', 'R', '1'))
    val repBytes = Rle.encode(Array.fill(levels.length)(0), 0)
    val defBytes = Rle.encode(levels, 1)
    val deltaBytes = encode(values, 16, 2, 32)
    val dataOffset = file.size().toLong
    val header = v2PageHeader(
      levels.length,
      levels.count(_ == 0),
      ParquetFormat.DeltaBinaryPacked,
      defBytes.length,
      repBytes.length,
      repBytes.length + defBytes.length + deltaBytes.length,
      repBytes.length + defBytes.length + deltaBytes.length,
    )
    file.write(header)
    file.write(repBytes)
    file.write(defBytes)
    file.write(deltaBytes)
    val total = header.length + repBytes.length + defBytes.length + deltaBytes.length
    val footer = footerOf(
      numRows,
      Vector(("opt", ParquetFormat.TypeInt32, true, None)),
      Vector((dataOffset, total.toLong, total.toLong, numRows)),
    )
    file.write(footer)
    PlainCodecs.writeLittleEndianInt(file, footer.length)
    file.write(Array[Byte]('P', 'A', 'R', '1'))
    val _ = Files.write(path, file.toByteArray)

  // ----- assertions -----

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  private def withTempDir(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-delta")
    try body(dir)
    finally
      dir.toFile.listFiles().foreach { file =>
        val _ = file.delete()
      }
      val _ = dir.toFile.delete()

  private def duckRows(path: Path, column: String): Vector[Option[String]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      val result = statement.executeQuery(
        s"SELECT CAST($column AS VARCHAR) FROM '${path.toString}' ORDER BY $column",
      )
      try
        val out = Vector.newBuilder[Option[String]]
        while result.next() do out += Option(result.getString(1))
        out.result()
      finally result.close()
    finally connection.close()

  // ----- file tests -----

  "v1 DELTA_BINARY_PACKED INT32" should "read required values over multiple blocks and miniblocks" in {
    withTempDir { dir =>
      val path = dir.resolve("delta-int32.parquet")
      val values = (0 until 400).map(i => i * 3 - 191).toArray
      writeV1File(
        path,
        values.length.toLong,
        Vector(
          V1Column(
            "id",
            ParquetFormat.TypeInt32,
            optional = false,
            Vector(V1Page(values.length, encode(values.map(_.toLong), 128, 4, 32))),
          ),
        ),
      )
      val schema = Vector(ColumnField("id", ColumnKind.Int32))
      cellsOf(ParquetReader.read(path, schema)) shouldBe values
        .map(v => Vector(Cell.Int32(v)))
        .toVector
      duckRows(path, "id") shouldBe values.map(v => Option(v.toString)).toVector
    }
  }

  "v1 DELTA_BINARY_PACKED INT64" should "read an optional column with nulls" in {
    withTempDir { dir =>
      val path = dir.resolve("delta-int64.parquet")
      val levels = Array(1, 1, 0, 1, 1, 0, 1)
      val values = Array(100L, -5L, 2000000L, Long.MaxValue, Long.MinValue)
      writeV1File(
        path,
        levels.length.toLong,
        Vector(
          V1Column(
            "lg",
            ParquetFormat.TypeInt64,
            optional = true,
            Vector(V1Page(levels.length, optionalPayload(levels, encode(values, 8, 1, 64)))),
          ),
        ),
      )
      val schema = Vector(ColumnField("lg", ColumnKind.Int64))
      cellsOf(ParquetReader.read(path, schema)) shouldBe Vector(
        Vector(Cell.Int64(100L)),
        Vector(Cell.Int64(-5L)),
        Vector(Cell.Null),
        Vector(Cell.Int64(2000000L)),
        Vector(Cell.Int64(Long.MaxValue)),
        Vector(Cell.Null),
        Vector(Cell.Int64(Long.MinValue)),
      )
    }
  }

  "v1 DELTA_BINARY_PACKED" should "read an all-null optional page with no value bytes" in {
    withTempDir { dir =>
      val path = dir.resolve("delta-all-null.parquet")
      val levels = Array.fill(4)(0)
      writeV1File(
        path,
        4L,
        Vector(
          V1Column(
            "opt",
            ParquetFormat.TypeInt32,
            optional = true,
            Vector(V1Page(4, levelsPrefix(levels))),
          ),
        ),
      )
      cellsOf(ParquetReader.read(path, Vector(ColumnField("opt", ColumnKind.Int32)))) shouldBe
        Vector.fill(4)(Vector(Cell.Null))
    }
  }

  "v1 DELTA_BINARY_PACKED" should "advance through a multi-page chunk" in {
    withTempDir { dir =>
      val path = dir.resolve("delta-multipage.parquet")
      writeV1File(
        path,
        6L,
        Vector(
          V1Column(
            "id",
            ParquetFormat.TypeInt32,
            optional = false,
            Vector(
              V1Page(3, encode(Array(1L, 2L, 3L), 16, 2, 32)),
              V1Page(3, encode(Array(10L, 9L, 8L), 16, 2, 32)),
            ),
          ),
        ),
      )
      cellsOf(ParquetReader.read(path, Vector(ColumnField("id", ColumnKind.Int32)))) shouldBe
        Vector(1, 2, 3, 10, 9, 8).map(v => Vector(Cell.Int32(v)))
    }
  }

  "v1 DELTA_BINARY_PACKED" should "refuse a FLOAT column by name" in {
    withTempDir { dir =>
      val path = dir.resolve("delta-float.parquet")
      writeV1File(
        path,
        3L,
        Vector(
          V1Column(
            "f",
            ParquetFormat.TypeFloat,
            optional = false,
            Vector(V1Page(3, encode(Array(1L, 2L, 3L), 16, 2, 32))),
          ),
        ),
      )
      val failure = intercept[IllegalArgumentException] {
        cellsOf(ParquetReader.read(path, Vector(ColumnField("f", ColumnKind.Float32))))
      }
      failure.getMessage should include("DELTA_BINARY_PACKED values of physical type 4")
    }
  }

  "v1 DELTA_BINARY_PACKED" should "refuse a truncated value section" in {
    withTempDir { dir =>
      val path = dir.resolve("delta-truncated.parquet")
      val full = encode(Array(10L, 12L, 9L, 9L, 400L, 2L, 3L, 4L, 5L), 16, 2, 32)
      writeV1File(
        path,
        9L,
        Vector(
          V1Column(
            "id",
            ParquetFormat.TypeInt32,
            optional = false,
            Vector(V1Page(9, full.dropRight(1))),
          ),
        ),
      )
      val failure = intercept[IllegalArgumentException] {
        cellsOf(ParquetReader.read(path, Vector(ColumnField("id", ColumnKind.Int32))))
      }
      failure.getMessage should include("truncated")
    }
  }

  "v2 DATA_PAGE_V2 DELTA_BINARY_PACKED" should "read an optional INT32 column with nulls" in {
    withTempDir { dir =>
      val path = dir.resolve("delta-v2.parquet")
      val levels = Array(1, 0, 1, 1, 0, 1)
      writeV2File(path, levels.length.toLong, levels, Array(7L, -3L, 42L, 42L))
      val schema = Vector(ColumnField("opt", ColumnKind.Int32))
      cellsOf(ParquetReader.read(path, schema)) shouldBe Vector(
        Vector(Cell.Int32(7)),
        Vector(Cell.Null),
        Vector(Cell.Int32(-3)),
        Vector(Cell.Int32(42)),
        Vector(Cell.Null),
        Vector(Cell.Int32(42)),
      )
    }
  }

end TestParquetDeltaBinary950
