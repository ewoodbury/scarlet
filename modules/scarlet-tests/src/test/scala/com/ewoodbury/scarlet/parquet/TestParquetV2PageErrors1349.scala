package com.ewoodbury.scarlet.parquet

import java.io.ByteArrayOutputStream

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{ScarletUnsupportedFailure, ScarletUserFailure}
import com.ewoodbury.scarlet.parquet.internal.*

/**
 * Assignment 1349: malformed v2 data page headers raise `ScarletUserFailure` with the messages
 * unchanged; nested-column shapes raise `ScarletUnsupportedFailure` instead. Each case drives
 * `ParquetV2Pages.read` directly with a synthetic header and a page buffer, and asserts the exact
 * class with `getClass`, not just the `IllegalArgumentException` superclass. The
 * repetition-nonzero and definition-level-exceeds-maximum throws are unreachable (the decoder
 * masks values to the level bit width), so they are not covered here.
 */
class TestParquetV2PageErrors1349 extends AnyFlatSpec with Matchers:

  private val where = "events.id"

  private val required: LeafSchema =
    LeafSchema("id", ParquetFormat.TypeInt32, optional = false, None, None, None, None, None, None)
  private val optional: LeafSchema =
    LeafSchema("opt", ParquetFormat.TypeInt32, optional = true, None, None, None, None, None, None)

  private def header(
      numValues: Int = 2,
      numNulls: Int = 0,
      numRows: Int = 2,
      uncompressedSize: Int = 8,
      compressedSize: Int = 8,
      defLen: Int = 0,
      repLen: Int = 0,
      isCompressed: Boolean = false,
  ): ParquetMeta.PageHeaderInfo =
    ParquetMeta.PageHeaderInfo(
      ParquetFormat.DataPageV2,
      compressedSize,
      uncompressedSize,
      numValues,
      ParquetFormat.Plain,
      headerBytes = 0,
      numNulls,
      numRows,
      defLen,
      repLen,
      isCompressed,
    )

  private def intBytes(values: Array[Int]): Array[Byte] =
    val out = ByteArrayOutputStream()
    PlainCodecs.int32(out, values)
    out.toByteArray

  /** Serves page bytes from a fixed buffer, as the file reader would. */
  private def serve(bytes: Array[Byte]): (Long, Array[Byte], Int, Int, String) => Unit =
    (offset, dest, from, len, _) => System.arraycopy(bytes, offset.toInt, dest, from, len)

  private def expectError(
      leaf: LeafSchema,
      h: ParquetMeta.PageHeaderInfo,
      page: Array[Byte],
      message: String,
      kind: Class[? <: IllegalArgumentException] = classOf[ScarletUserFailure],
  ): Unit =
    val thrown =
      the[IllegalArgumentException] thrownBy
        ParquetV2Pages.read(where, leaf, ParquetFormat.Uncompressed, 0L, h, serve(page))
    thrown.getClass shouldBe kind
    thrown.getMessage shouldBe message

  "ParquetV2Pages" should "read a valid required-leaf page" in {
    val out = ByteArrayOutputStream()
    PlainCodecs.int32(out, Array(7, 9))
    val page = out.toByteArray
    ParquetV2Pages.read(
      where,
      required,
      ParquetFormat.Uncompressed,
      0L,
      header(),
      serve(page),
    ) shouldBe page
  }

  it should "refuse a header missing its counts" in {
    expectError(
      required,
      header(numValues = -1),
      Array.emptyByteArray,
      s"$where: a v2 data page header is missing its counts",
    )
    expectError(
      required,
      header(numRows = -1),
      Array.emptyByteArray,
      s"$where: a v2 data page header is missing its counts",
    )
  }

  it should "refuse more nulls than values" in {
    expectError(
      required,
      header(numNulls = 3),
      Array.emptyByteArray,
      s"$where: a v2 data page reports 3 nulls in 2 values",
    )
  }

  it should "refuse rows that do not match values" in {
    // Nested columns are an unsupported shape, not a corrupt header.
    expectError(
      required,
      header(numRows = 3),
      Array.emptyByteArray,
      s"$where: a v2 data page holds 2 values in 3 rows; nested columns are not supported",
      classOf[ScarletUnsupportedFailure],
    )
  }

  it should "refuse a negative level length" in {
    expectError(
      required,
      header(defLen = -1),
      Array.emptyByteArray,
      s"$where: a v2 data page has a negative level length",
    )
    expectError(
      required,
      header(repLen = -1),
      Array.emptyByteArray,
      s"$where: a v2 data page has a negative level length",
    )
  }

  it should "refuse definition bytes on a required leaf" in {
    expectError(
      required,
      header(defLen = 2),
      Array.emptyByteArray,
      s"$where: a required leaf carries 2 definition-level bytes",
    )
  }

  it should "refuse an optional leaf with no definition-level section" in {
    expectError(
      optional,
      header(),
      Array.emptyByteArray,
      s"$where: an optional leaf's v2 data page has no definition-level section",
    )
  }

  it should "refuse level lengths past the uncompressed size" in {
    expectError(
      required,
      header(uncompressedSize = 2, repLen = 3),
      Array.emptyByteArray,
      s"$where: a v2 data page's level lengths exceed its uncompressed size 2",
    )
  }

  it should "refuse a truncated definition-level section" in {
    // An RLE run of length 1 whose value byte is missing.
    expectError(
      optional,
      header(numNulls = 1, uncompressedSize = 9, defLen = 1),
      Array(2.toByte),
      s"$where: a v2 data page's level section is truncated or malformed",
    )
  }

  it should "refuse definition levels marking the wrong number of nulls" in {
    // Two present levels, but the header claims one null.
    val page = Rle.encode(Array(1, 1), 1) ++ intBytes(Array(10, 20))
    expectError(
      optional,
      header(numNulls = 1, uncompressedSize = 6, compressedSize = 6, defLen = 2),
      page,
      s"$where: a v2 data page's definition levels mark 0 nulls, its header says 1",
    )
  }

  it should "refuse level lengths past the compressed size" in {
    // valuesSize is 6 (fine), but packedSize is 1 - 2 - 0 = -1.
    val page = Array(4.toByte, 0.toByte)
    expectError(
      required,
      header(uncompressedSize = 8, compressedSize = 1, repLen = 2),
      page,
      s"$where: a v2 data page's level lengths exceed its compressed size 1",
    )
  }
