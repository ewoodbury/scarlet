package com.ewoodbury.scarlet.io

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row, ScarletUserFailure}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Assignment 1292: malformed UTF-8 in a projected CSV Utf8 field or in the header / inference
 * sample is refused with a `ScarletUserFailure` naming the record and the column, instead of being
 * silently replaced. Valid UTF-8, binary fields, and unprojected columns are unchanged.
 */
class TestCsvInvalidUtf81292 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("i", ColumnKind.Int32),
    ColumnField("s", ColumnKind.Utf8),
  )
  private val header = "i,s\n".getBytes(StandardCharsets.UTF_8)

  private def readBytes(
      bytes: Array[Byte],
      fields: Vector[ColumnField] = schema,
  ): Dataset[Row] =
    CsvReader.read(new ByteArrayInputStream(bytes), fields, ',', hasHeader = true, None)

  private def readText(text: String): Dataset[Row] =
    readBytes(text.getBytes(StandardCharsets.UTF_8))

  private def malformed(value: Array[Byte], prefix: Array[Byte]): Array[Byte] =
    header ++ prefix ++ value ++ "\n".getBytes(StandardCharsets.UTF_8)

  private def shouldRefuse(bytes: Array[Byte], message: String): Unit =
    val thrown = the[ScarletUserFailure] thrownBy readBytes(bytes)
    thrown.getMessage shouldBe message

  "malformed Utf8 fields" should "refuse 0xFF" in {
    shouldRefuse(
      malformed(Array(0xff.toByte), "1,".getBytes(StandardCharsets.UTF_8)),
      "line 2, column s: '�': invalid UTF-8",
    )
  }

  it should "refuse a truncated multibyte sequence" in {
    val thrown = the[ScarletUserFailure] thrownBy readBytes(
      malformed(Array(0xe2.toByte, 0x82.toByte), "1,".getBytes(StandardCharsets.UTF_8)),
    )
    thrown.getMessage should include("line 2, column s")
    thrown.getMessage should include("invalid UTF-8")
  }

  it should "refuse an overlong encoding" in {
    val thrown = the[ScarletUserFailure] thrownBy readBytes(
      malformed(Array(0xc0.toByte, 0xaf.toByte), "1,".getBytes(StandardCharsets.UTF_8)),
    )
    thrown.getMessage should include("line 2, column s")
    thrown.getMessage should include("invalid UTF-8")
  }

  it should "refuse an encoded surrogate" in {
    val thrown = the[ScarletUserFailure] thrownBy readBytes(
      malformed(
        Array(0xed.toByte, 0xa0.toByte, 0x80.toByte),
        "1,".getBytes(StandardCharsets.UTF_8),
      ),
    )
    thrown.getMessage should include("line 2, column s")
    thrown.getMessage should include("invalid UTF-8")
  }

  it should "refuse a malformed header" in {
    val badHeader = Array(0xff.toByte, ','.toByte, 's'.toByte, '\n'.toByte) ++
      "1,ok\n".getBytes(StandardCharsets.UTF_8)
    val thrown = the[ScarletUserFailure] thrownBy readBytes(badHeader)
    thrown.getMessage shouldBe "line 1, field 1: invalid UTF-8"
  }

  it should "refuse a malformed value through batches" in {
    val thrown = the[ScarletUserFailure] thrownBy
      CsvReader
        .batches(
          new ByteArrayInputStream(
            malformed(Array(0xff.toByte), "1,".getBytes(StandardCharsets.UTF_8)),
          ),
          schema,
          1,
          ',',
          hasHeader = true,
          None,
        )
        .toVector
    thrown.getMessage should include("line 2, column s")
    thrown.getMessage should include("invalid UTF-8")
  }

  it should "refuse a malformed value through infer" in {
    val thrown = the[ScarletUserFailure] thrownBy
      CsvReader.infer(
        new ByteArrayInputStream(
          malformed(Array(0xff.toByte), "1,".getBytes(StandardCharsets.UTF_8)),
        ),
        ',',
        1000,
      )
    thrown.getMessage should include("invalid UTF-8")
  }

  it should "refuse a malformed header through infer" in {
    val badHeader = Array(0xff.toByte, ','.toByte, 's'.toByte, '\n'.toByte) ++
      "1,ok\n".getBytes(StandardCharsets.UTF_8)
    val thrown = the[ScarletUserFailure] thrownBy CsvReader.infer(
      new ByteArrayInputStream(badHeader),
      ',',
      1000,
    )
    thrown.getMessage shouldBe "line 1, field 1: invalid UTF-8"
  }

  it should "leave an unprojected malformed column alone" in {
    val bytes = header ++
      "1,".getBytes(StandardCharsets.UTF_8) ++ Array(0xff.toByte) ++ "\n".getBytes(
        StandardCharsets.UTF_8,
      )
    val projected = CsvReader.read(
      new ByteArrayInputStream(bytes),
      schema,
      ',',
      hasHeader = true,
      Some(Vector("i")),
    )
    IoTestSupport.cellsOf(projected) shouldBe Vector(Vector(Cell.Int32(1)))
  }

  "valid Utf8 fields" should "read ASCII, accented, emoji, a literal U+FFFD, and empty fields" in {
    val cells = IoTestSupport.cellsOf(
      readText("i,s\n1,plain\n2,éclair\n3,🔥\n4,�\n5,\n"),
    )
    cells shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Utf8("plain")),
      Vector(Cell.Int32(2), Cell.Utf8("éclair")),
      Vector(Cell.Int32(3), Cell.Utf8("🔥")),
      Vector(Cell.Int32(4), Cell.Utf8("�")),
      Vector(Cell.Int32(5), Cell.Null),
    )
  }

  it should "read quoted fields" in {
    val cells = IoTestSupport.cellsOf(readText("i,s\n1,\"hello, world\"\n2,\"éclair\"\n"))
    cells shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Utf8("hello, world")),
      Vector(Cell.Int32(2), Cell.Utf8("éclair")),
    )
  }

  it should "read a multibyte character split across a 16-byte buffer" in {
    val bytes = "i,s\n1,éclair\n".getBytes(StandardCharsets.UTF_8)
    val cells = CsvReader
      .readWithBuffer(new ByteArrayInputStream(bytes), schema, 1, ',', true, None, 16)
      .collect()
      .map(_.cells)
      .toVector
    cells shouldBe Vector(Vector(Cell.Int32(1), Cell.Utf8("éclair")))
  }
