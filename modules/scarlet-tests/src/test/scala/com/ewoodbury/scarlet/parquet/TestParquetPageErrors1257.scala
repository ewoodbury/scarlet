package com.ewoodbury.scarlet.parquet

import java.io.ByteArrayOutputStream
import java.nio.file.{Files, Path}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.parquet.internal.*

/**
 * Assignment 1257: corrupt v2-page and DELTA_BINARY_PACKED errors reach the caller as
 * `ScarletUserFailure` (or `ScarletUnsupportedFailure` for nested columns and unsupported physical
 * types) with the messages the plain throws used. The v2 cases go through `ParquetReader.read` on
 * fixture files built over the module's own Thrift and RLE primitives, as in 949; the
 * DELTA_BINARY_PACKED cases go through the same reader on v1 pages with hand-crafted payloads, as
 * in 950. The negative-count, past-the-end, and physical-type branches are only reachable by
 * calling the internal decoder, so those three test it directly.
 */
class TestParquetPageErrors1257 extends AnyFlatSpec with Matchers:

  // ----- v2 fixture builder -----

  private final case class V2Spec(
      numValues: Int,
      numNulls: Int,
      numRows: Int,
      defLevels: Option[Array[Int]],
      repLevels: Option[Array[Int]],
      values: Array[Byte],
      optional: Boolean = true,
      lieDefLen: Int = 0,
      lieCompressed: Int = 0,
      defLenOverride: Option[Int] = None,
  )

  private def intPlain(values: Array[Int]): Array[Byte] =
    val out = ByteArrayOutputStream()
    PlainCodecs.int32(out, values)
    out.toByteArray

  private def v2PageHeader(
      numValues: Int,
      numNulls: Int,
      numRows: Int,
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
      v2.intField(3, numRows.toLong)
      v2.intField(4, ParquetFormat.Plain.toLong)
      v2.intField(5, defLen.toLong)
      v2.intField(6, repLen.toLong)
      v2.boolField(7, false)
    }
    header.stop()
    header.bytes

  private def writeV2File(path: Path, spec: V2Spec): Unit =
    val file = ByteArrayOutputStream()
    file.write(Array[Byte]('P', 'A', 'R', '1'))
    val repBytes =
      repLevels(spec)
        .map(levels => Rle.encode(levels, 0))
        .getOrElse(Rle.encode(Array.emptyIntArray, 0))
    val defBytes =
      spec.defLevels.map(levels => Rle.encode(levels, 1)).getOrElse(Array.emptyByteArray)
    val header = v2PageHeader(
      spec.numValues,
      spec.numNulls,
      spec.numRows,
      spec.defLenOverride.getOrElse(defBytes.length + spec.lieDefLen),
      repBytes.length,
      repBytes.length + defBytes.length + spec.values.length,
      repBytes.length + defBytes.length + spec.values.length + spec.lieCompressed,
    )
    val dataOffset = file.size().toLong
    file.write(header)
    file.write(repBytes)
    file.write(defBytes)
    file.write(spec.values)
    val total = header.length + repBytes.length + defBytes.length + spec.values.length
    val footerCount = if spec.numValues < 0 then 1L else spec.numValues.toLong
    val footer = footerOf(
      footerCount,
      spec.optional,
      dataOffset,
      total.toLong,
      footerCount,
    )
    file.write(footer)
    PlainCodecs.writeLittleEndianInt(file, footer.length)
    file.write(Array[Byte]('P', 'A', 'R', '1'))
    val _ = Files.write(path, file.toByteArray)

  private def repLevels(spec: V2Spec): Option[Array[Int]] =
    spec.repLevels.orElse(Some(Array.fill(math.max(spec.numValues, 0))(0)))

  private def footerOf(
      numRows: Long,
      optional: Boolean,
      dataOffset: Long,
      total: Long,
      values: Long,
  ): Array[Byte] =
    val metaOut = ByteArrayOutputStream()
    val meta = ThriftStruct(metaOut)
    meta.intField(1, 1L)
    meta.listHeader(2, 2, Thrift.StructType)
    meta.listStruct { root =>
      root.textField(4, "schema")
      root.intField(5, 1L)
    }
    meta.listStruct { element =>
      element.intField(1, ParquetFormat.TypeInt32.toLong)
      element.intField(
        3,
        (if optional then ParquetFormat.RepetitionOptional
         else ParquetFormat.RepetitionRequired).toLong,
      )
      element.textField(4, "opt")
    }
    meta.longField(3, numRows)
    meta.listHeader(4, 1, Thrift.StructType)
    meta.listStruct { rowGroup =>
      rowGroup.listHeader(1, 1, Thrift.StructType)
      rowGroup.listStruct { columnChunk =>
        columnChunk.longField(2, dataOffset)
        columnChunk.structField(3) { metaData =>
          metaData.intField(1, ParquetFormat.TypeInt32.toLong)
          metaData.listHeader(2, 2, Thrift.I32)
          metaData.intElement(ParquetFormat.Plain.toLong)
          metaData.intElement(ParquetFormat.Rle.toLong)
          metaData.listHeader(3, 1, Thrift.Binary)
          metaData.stringElement("opt")
          metaData.intField(4, ParquetFormat.Uncompressed.toLong)
          metaData.longField(5, values)
          metaData.longField(6, total)
          metaData.longField(7, total)
          metaData.longField(9, dataOffset)
        }
      }
      rowGroup.longField(2, total)
      rowGroup.longField(3, numRows)
    }
    meta.textField(6, "scarlet-parquet-v2-errors")
    meta.stop()
    meta.bytes

  // ----- v1 DELTA_BINARY_PACKED fixture builder -----

  private def writeDeltaFile(path: Path, numValues: Int, payload: Array[Byte]): Unit =
    val file = ByteArrayOutputStream()
    file.write(Array[Byte]('P', 'A', 'R', '1'))
    val header = ThriftStruct(ByteArrayOutputStream())
    header.intField(1, ParquetFormat.DataPage.toLong)
    header.intField(2, payload.length.toLong)
    header.intField(3, payload.length.toLong)
    header.structField(5) { data =>
      data.intField(1, numValues.toLong)
      data.intField(2, ParquetFormat.DeltaBinaryPacked.toLong)
      data.intField(3, ParquetFormat.Rle.toLong)
      data.intField(4, ParquetFormat.Rle.toLong)
    }
    header.stop()
    val headerBytes = header.bytes
    val dataOffset = file.size().toLong
    file.write(headerBytes)
    file.write(payload)
    val total = headerBytes.length + payload.length
    val metaOut = ByteArrayOutputStream()
    val meta = ThriftStruct(metaOut)
    meta.intField(1, 1L)
    meta.listHeader(2, 2, Thrift.StructType)
    meta.listStruct { root =>
      root.textField(4, "schema")
      root.intField(5, 1L)
    }
    meta.listStruct { element =>
      element.intField(1, ParquetFormat.TypeInt32.toLong)
      element.intField(3, ParquetFormat.RepetitionRequired.toLong)
      element.textField(4, "id")
    }
    meta.longField(3, numValues.toLong)
    meta.listHeader(4, 1, Thrift.StructType)
    meta.listStruct { rowGroup =>
      rowGroup.listHeader(1, 1, Thrift.StructType)
      rowGroup.listStruct { columnChunk =>
        columnChunk.longField(2, dataOffset)
        columnChunk.structField(3) { metaData =>
          metaData.intField(1, ParquetFormat.TypeInt32.toLong)
          metaData.listHeader(2, 3, Thrift.I32)
          metaData.intElement(ParquetFormat.Plain.toLong)
          metaData.intElement(ParquetFormat.Rle.toLong)
          metaData.intElement(ParquetFormat.DeltaBinaryPacked.toLong)
          metaData.listHeader(3, 1, Thrift.Binary)
          metaData.stringElement("id")
          metaData.intField(4, ParquetFormat.Uncompressed.toLong)
          metaData.longField(5, numValues.toLong)
          metaData.longField(6, total.toLong)
          metaData.longField(7, total.toLong)
          metaData.longField(9, dataOffset)
        }
      }
      rowGroup.longField(2, total.toLong)
      rowGroup.longField(3, numValues.toLong)
    }
    meta.textField(6, "scarlet-parquet-delta-errors")
    meta.stop()
    val footer = meta.bytes
    file.write(footer)
    PlainCodecs.writeLittleEndianInt(file, footer.length)
    file.write(Array[Byte]('P', 'A', 'R', '1'))
    val _ = Files.write(path, file.toByteArray)

  // ----- assertions -----

  private def withTempDir(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-page-errors")
    try body(dir)
    finally
      dir.toFile.listFiles().foreach { file =>
        val _ = file.delete()
      }
      val _ = dir.toFile.delete()

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  private def expectUser(path: Path, schema: Vector[ColumnField], message: String): Unit =
    val failure = intercept[IllegalArgumentException] { cellsOf(ParquetReader.read(path, schema)) }
    failure.getClass shouldBe classOf[ScarletUserFailure]
    failure.getMessage should include(message)

  private def expectUnsupported(path: Path, schema: Vector[ColumnField], message: String): Unit =
    val failure = intercept[IllegalArgumentException] { cellsOf(ParquetReader.read(path, schema)) }
    failure.getClass shouldBe classOf[ScarletUnsupportedFailure]
    failure.getMessage should include(message)

  private val optSchema: Vector[ColumnField] = Vector(ColumnField("opt", ColumnKind.Int32))
  private val idSchema: Vector[ColumnField] = Vector(ColumnField("id", ColumnKind.Int32))

  // ----- v2 page errors through the reader -----

  "a v2 page reporting more nulls than values" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-too-many-nulls.parquet")
      writeV2File(
        path,
        V2Spec(4, 5, 4, Some(Array(1, 1, 1, 1)), None, intPlain(Array(7, 8, 9, 10))),
      )
      expectUser(path, optSchema, "reports 5 nulls in 4 values")
    }
  }

  "a v2 page holding values in fewer rows" should "refuse as unsupported" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-nested-rows.parquet")
      writeV2File(
        path,
        V2Spec(4, 0, 3, Some(Array(1, 1, 1, 1)), None, intPlain(Array(7, 8, 9, 10))),
      )
      expectUnsupported(path, optSchema, "nested columns are not supported")
    }
  }

  "a v2 page with a negative level length" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-negative-level.parquet")
      writeV2File(
        path,
        V2Spec(2, 0, 2, Some(Array(1, 1)), None, intPlain(Array(7, 8)), defLenOverride = Some(-1)),
      )
      expectUser(path, optSchema, "negative level length")
    }
  }

  "a required leaf carrying definition-level bytes" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-required-levels.parquet")
      writeV2File(
        path,
        V2Spec(2, 0, 2, Some(Array(1, 1)), None, intPlain(Array(7, 8)), optional = false),
      )
      expectUser(path, optSchema, "required leaf carries")
    }
  }

  "an optional leaf with no definition-level section" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-no-levels.parquet")
      writeV2File(path, V2Spec(2, 0, 2, None, None, intPlain(Array(7, 8))))
      expectUser(path, optSchema, "no definition-level section")
    }
  }

  "a v2 page whose level lengths exceed its uncompressed size" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-levels-too-long.parquet")
      writeV2File(
        path,
        V2Spec(4, 1, 4, Some(Array(1, 0, 1, 1)), None, intPlain(Array(7, 8, 9)), lieDefLen = 100),
      )
      expectUser(path, optSchema, "level lengths exceed its uncompressed size")
    }
  }

  "a v2 page whose compressed size leaves no room for the values" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-compressed-too-short.parquet")
      writeV2File(
        path,
        V2Spec(2, 0, 2, Some(Array(1, 1)), None, intPlain(Array(7, 8)), lieCompressed = -9),
      )
      expectUser(path, optSchema, "level lengths exceed its compressed size")
    }
  }

  "a v2 page with a definition level above 1" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-definition-level.parquet")
      writeV2File(
        path,
        V2Spec(4, 0, 4, Some(Array(2, 1, 1, 1)), None, intPlain(Array(7, 8, 9, 10))),
      )
      expectUser(path, optSchema, "definition level 2 exceeds the maximum of 1")
    }
  }

  "a v2 page whose definition levels mark the wrong null count" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-null-count.parquet")
      writeV2File(
        path,
        V2Spec(4, 1, 4, Some(Array(1, 1, 1, 1)), None, intPlain(Array(7, 8, 9, 10))),
      )
      expectUser(path, optSchema, "mark 0 nulls")
    }
  }

  "a v2 page with a truncated level section" should "refuse as a user failure keeping the cause" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-truncated-levels.parquet")
      writeV2File(path, V2Spec(4, 0, 4, Some(Array(1, 1)), None, intPlain(Array(7, 8, 9, 10))))
      val failure = intercept[IllegalArgumentException] {
        cellsOf(ParquetReader.read(path, optSchema))
      }
      failure.getClass shouldBe classOf[ScarletUserFailure]
      failure.getMessage should include("truncated or malformed")
      failure.getCause shouldBe a[IndexOutOfBoundsException]
    }
  }

  // ----- DELTA_BINARY_PACKED errors through the reader -----

  "a delta section with a non-positive shape" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("delta-non-positive.parquet")
      writeDeltaFile(path, 2, Array[Byte](0x00, 0x01, 0x02))
      expectUser(path, idSchema, "not a positive shape")
    }
  }

  "a delta section declaring fewer values than the page" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("delta-declares-fewer.parquet")
      writeDeltaFile(path, 3, Array[Byte](0x08, 0x01, 0x02, 0x00, 0x00, 0x00))
      expectUser(path, idSchema, "declares 2 values, the page holds 3")
    }
  }

  "a delta section whose block size is not a multiple of its miniblocks" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("delta-not-multiple.parquet")
      writeDeltaFile(path, 3, Array[Byte](0x03, 0x02, 0x03, 0x00, 0x00, 0x00))
      expectUser(path, idSchema, "not a multiple")
    }
  }

  "a delta header count above the Int range" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("delta-count-too-large.parquet")
      writeDeltaFile(
        path,
        1,
        Array[Byte](0x80.toByte, 0x80.toByte, 0x80.toByte, 0x80.toByte, 0x08),
      )
      expectUser(path, idSchema, "2147483648 is outside the Int range")
    }
  }

  "a delta section truncated in an unsigned LEB128 value" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("delta-truncated-varint.parquet")
      writeDeltaFile(path, 1, Array.emptyByteArray)
      expectUser(path, idSchema, "truncated in an unsigned LEB128 value")
    }
  }

  "a delta section truncated in a bit-width byte" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("delta-truncated-width.parquet")
      writeDeltaFile(path, 2, Array[Byte](0x10, 0x02, 0x02, 0x00, 0x00, 0x00))
      expectUser(path, idSchema, "truncated in a bit-width byte")
    }
  }

  "a delta section truncated in bit-packed values" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("delta-truncated-bits.parquet")
      writeDeltaFile(path, 2, Array[Byte](0x10, 0x02, 0x02, 0x00, 0x00, 0x08, 0x00))
      expectUser(path, idSchema, "truncated in bit-packed values")
    }
  }

  "a delta section with a bit width above the physical width" should "refuse as a user failure" in {
    withTempDir { dir =>
      val path = dir.resolve("delta-bit-width.parquet")
      writeDeltaFile(path, 2, Array[Byte](0x08, 0x01, 0x02, 0x00, 0x00, 0x21))
      expectUser(path, idSchema, "bit width 33 is above 32")
    }
  }

  // ----- decoder-only branches -----

  "a delta decoder asked for a negative value count" should "refuse as a user failure" in {
    val failure = intercept[IllegalArgumentException] {
      ParquetDeltaBinary.decodeInts("test", Array.emptyByteArray, 0, -1)
    }
    failure.getClass shouldBe classOf[ScarletUserFailure]
    failure.getMessage should include("negative value count -1")
  }

  "a delta decoder starting past the end of its page" should "refuse as a user failure" in {
    val failure = intercept[IllegalArgumentException] {
      ParquetDeltaBinary.decodeInts("test", Array[Byte](0x01), 5, 1)
    }
    failure.getClass shouldBe classOf[ScarletUserFailure]
    failure.getMessage should include("starts at 5, past the end of its page")
  }

  "a delta decoder on a physical type it cannot carry" should "refuse as unsupported" in {
    val leaf = LeafSchema(
      "txt",
      ParquetFormat.TypeByteArray,
      optional = false,
      typeLength = None,
      converted = None,
      logical = None,
      decimalPrecision = None,
      decimalScale = None,
      timestampUnit = None,
    )
    val header = ParquetMeta.PageHeaderInfo(
      ParquetFormat.DataPage,
      compressedSize = 1,
      uncompressedSize = 1,
      numValues = 1,
      ParquetFormat.DeltaBinaryPacked,
      headerBytes = 1,
    )
    val failure = intercept[IllegalArgumentException] {
      ParquetPageForms.plain("test", leaf, header, Array[Byte](0))
    }
    failure.getClass shouldBe classOf[ScarletUnsupportedFailure]
    failure.getMessage should include("physical type 6 are not supported")
  }

end TestParquetPageErrors1257
