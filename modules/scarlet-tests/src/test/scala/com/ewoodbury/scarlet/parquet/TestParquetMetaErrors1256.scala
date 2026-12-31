package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, Row, ScarletUserFailure}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{ParquetMeta, ThriftReader}

/**
 * Assignment 1256: malformed Parquet footers and metadata raise `ScarletUserFailure` (bad input)
 * with the message unchanged, instead of a plain `IllegalArgumentException`.
 */
class TestParquetMetaErrors1256 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
  )

  private def sample(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array(1, 2), Array(true, false)),
        WideInput.nullableStrings("name", Array("ada", "bob"), Array(true, true)),
      ),
      1,
    )

  private def expectUser(path: Path, message: String): Unit =
    val failure = intercept[IllegalArgumentException](ParquetReader.read(path, schema))
    failure.getClass shouldBe classOf[ScarletUserFailure]
    failure.getMessage should include(message)

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-meta-errors-1256")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  "a file too short to be Parquet" should "raise ScarletUserFailure" in {
    withTempPath { path =>
      ParquetWriter.write(sample(), path)
      Files.write(path, Files.readAllBytes(path).take(4))
      expectUser(path, "the file is too short to be Parquet")
    }
  }

  "a file without the trailing magic" should "raise ScarletUserFailure" in {
    withTempPath { path =>
      ParquetWriter.write(sample(), path)
      val bytes = Files.readAllBytes(path)
      val broken = bytes.clone()
      broken(broken.length - 1) = 'X'.toByte
      Files.write(path, broken)
      expectUser(path, "the file does not end with the Parquet magic")
    }
  }

  "a file without the leading magic" should "raise ScarletUserFailure" in {
    withTempPath { path =>
      ParquetWriter.write(sample(), path)
      val bytes = Files.readAllBytes(path)
      val corrupted = bytes.clone()
      corrupted(0) = 'Z'.toByte
      Files.write(path, corrupted)
      expectUser(path, "the file does not start with the Parquet magic")
    }
  }

  "an implausible footer length" should "raise ScarletUserFailure" in {
    withTempPath { path =>
      ParquetWriter.write(sample(), path)
      val bytes = Files.readAllBytes(path)
      val lying = bytes.clone()
      lying(bytes.length - 8) = 0xff.toByte
      lying(bytes.length - 7) = 0xff.toByte
      lying(bytes.length - 6) = 0x7f.toByte
      lying(bytes.length - 5) = 0x00
      Files.write(path, lying)
      expectUser(path, "implausible")
    }
  }

  "a length past the end of a page header" should "fail before anything of that size is made" in {
    // 1,500,000,000 as a varint, after field 15 as a binary, a list of booleans, and a map.
    val length = Array[Byte](0x80.toByte, 0xde.toByte, 0xa0.toByte, 0xcb.toByte, 0x05)
    Seq(Array[Byte](0xf8.toByte), Array[Byte](0xf9.toByte, 0xf1.toByte), Array[Byte](0xfb.toByte))
      .foreach { field =>
        val header = field ++ length ++ new Array[Byte](32)
        val failure = intercept[IllegalArgumentException](
          ParquetMeta.parsePageHeader(ThriftReader(header)),
        )
        failure.getMessage should include("of 1500000000 is past the end")
      }
  }

  "a v2 data page header without data_page_header_v2" should "raise ScarletUserFailure" in {
    // Compact protocol: field 1 (type I32) page_type = 3 (DataPageV2, zigzag 6), field 2
    // uncompressed_page_size = 0, field 3 compressed_page_size = 0, then STOP.
    val header = Array[Byte](0x15, 0x06, 0x15, 0x00, 0x15, 0x00, 0x00)
    val failure = intercept[IllegalArgumentException](
      ParquetMeta.parsePageHeader(ThriftReader(header)),
    )
    failure.getClass shouldBe classOf[ScarletUserFailure]
    failure.getMessage shouldBe "a v2 data page header has no data_page_header_v2"
  }
