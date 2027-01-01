package com.ewoodbury.scarlet.parquet.internal

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Every defined encoding has a name for refusal text, and unknown values fall back. */
final class TestParquetFormatEncodingNames1541 extends AnyFunSuite with Matchers:

  test("every defined encoding has a name") {
    ParquetFormat.encodingName(ParquetFormat.Plain) shouldBe "PLAIN"
    ParquetFormat.encodingName(ParquetFormat.PlainDictionary) shouldBe "PLAIN_DICTIONARY"
    ParquetFormat.encodingName(ParquetFormat.Rle) shouldBe "RLE"
    ParquetFormat.encodingName(ParquetFormat.BitPacked) shouldBe "BIT_PACKED"
    ParquetFormat.encodingName(ParquetFormat.DeltaBinaryPacked) shouldBe "DELTA_BINARY_PACKED"
    ParquetFormat.encodingName(ParquetFormat.DeltaLengthByteArray) shouldBe "DELTA_LENGTH_BYTE_ARRAY"
    ParquetFormat.encodingName(ParquetFormat.DeltaByteArray) shouldBe "DELTA_BYTE_ARRAY"
    ParquetFormat.encodingName(ParquetFormat.RleDictionary) shouldBe "RLE_DICTIONARY"
    ParquetFormat.encodingName(ParquetFormat.ByteStreamSplit) shouldBe "BYTE_STREAM_SPLIT"
  }

  test("unknown encodings fall back") {
    ParquetFormat.encodingName(99) shouldBe "encoding 99"
  }
