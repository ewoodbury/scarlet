package com.ewoodbury.scarlet.arrow

import java.nio.file.{Files, Path}

import org.scalatest.funsuite.AnyFunSuite

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{BinaryBytes, Cell, ColumnField, ColumnKind, Row}

/**
 * Reads Arrow IPC stream files built by [[ArrowTestWriter]] (an independent FlatBuffers encoder)
 * and checks every cell against the values written.
 */
class TestArrowReader1634 extends AnyFunSuite:

  private val W = ArrowTestWriter

  private def writeFile(bytes: Array[Byte]): Path =
    val path = Files.createTempFile("arrow1634", ".arrow")
    Files.write(path, bytes)
    path

  private def cellsOf(dataset: Dataset[Row]): Vector[Vector[Cell]] =
    dataset.collect().map(_.cells).toVector

  private def expect(
      bytes: Array[Byte],
      schema: Vector[ColumnField],
      expected: Vector[Vector[Cell]],
  ): Unit =
    assert(cellsOf(ArrowReader.read(writeFile(bytes), schema)) == expected)

  test("scalar types and nulls") {
    val present = Vector(true, false, true)
    val leaves = Vector(
      W.leaf(present, nullable = true, Vector((W.ints(Vector(1, 0, -3)), 4))),
      W.leaf(present, nullable = true, Vector((W.longs(Vector(10000000000L, 0L, -7L)), 8))),
      W.leaf(present, nullable = true, Vector((W.floats(Vector(1.5f, 0f, -0.5f)), 4))),
      W.leaf(present, nullable = true, Vector((W.doubles(Vector(2.25, 0.0, -9.75)), 8))),
      W.leaf(present, nullable = true, Vector((W.bools(Vector(true, false, false)), 1))),
      W.leaf(
        present,
        nullable = true,
        Vector(
          (W.offsets(Vector("alpha", "", "beta")), 4),
          (W.offsetBytes(Vector("alpha", "", "beta")), 1),
        ),
      ),
      W.leaf(
        present,
        nullable = true,
        Vector((W.offsets(Vector("ab", "", "")), 4), (W.offsetBytes(Vector("ab", "", "")), 1)),
      ),
    )
    val fields = Vector(
      W.field("i32", true, 2, W.intType(32, true)),
      W.field("i64", true, 2, W.intType(64, true)),
      W.field("f32", true, 3, W.floatType(1)),
      W.field("f64", true, 3, W.floatType(2)),
      W.field("flag", true, 24, W.boolType()),
      W.field("name", true, 5, W.emptyType()),
      W.field("blob", true, 4, W.emptyType()),
    )
    val schema = Vector(
      ColumnField("i32", ColumnKind.Int32),
      ColumnField("i64", ColumnKind.Int64),
      ColumnField("f32", ColumnKind.Float32),
      ColumnField("f64", ColumnKind.Float64),
      ColumnField("flag", ColumnKind.Bool),
      ColumnField("name", ColumnKind.Utf8),
      ColumnField("blob", ColumnKind.Binary),
    )
    val expected = Vector(
      Vector(
        Cell.Int32(1),
        Cell.Int64(10000000000L),
        Cell.Float32(1.5f),
        Cell.Float64(2.25),
        Cell.Bool(true),
        Cell.Utf8("alpha"),
        Cell.Binary(BinaryBytes("ab".getBytes(java.nio.charset.StandardCharsets.UTF_8))),
      ),
      Vector.fill(7)(Cell.Null),
      Vector(
        Cell.Int32(-3),
        Cell.Int64(-7L),
        Cell.Float32(-0.5f),
        Cell.Float64(-9.75),
        Cell.Bool(false),
        Cell.Utf8("beta"),
        Cell.Binary(BinaryBytes(Array.emptyByteArray)),
      ),
    )
    expect(W.streamFileWithBody(fields, 3, leaves), schema, expected)
  }

  test("date, timestamp and decimal") {
    val present = Vector(true, true)
    val leaves = Vector(
      W.leaf(present, nullable = true, Vector((W.ints(Vector(20010, 0)), 4))),
      W.leaf(present, nullable = true, Vector((W.longs(Vector(1812318245000000L, 0L)), 8))),
      W.leaf(present, nullable = true, Vector((W.decimals(Vector(1234L, -1L)), 16))),
    )
    val fields = Vector(
      W.field("d", true, 8, W.dateType(0)),
      W.field("ts", true, 10, W.timestampType(2)),
      W.field("amount", true, 7, W.decimalType(10, 2)),
    )
    val schema = Vector(
      ColumnField("d", ColumnKind.Date),
      ColumnField("ts", ColumnKind.Timestamp),
      ColumnField("amount", ColumnKind.Decimal(10, 2)),
    )
    val expected = Vector(
      Vector(Cell.Date(20010), Cell.Timestamp(1812318245000000L), Cell.Decimal(10, 2, 1234L)),
      Vector(Cell.Date(0), Cell.Timestamp(0L), Cell.Decimal(10, 2, -1L)),
    )
    expect(W.streamFileWithBody(fields, 2, leaves), schema, expected)
  }

  test("dictionary-encoded utf8 keeps codes") {
    val dictionary =
      W.dictionaryMessage(0L, Vector("alpha", "beta", "gamma"), Vector(true, true, true))
    val present = Vector(true, true, true, true)
    val leaves = Vector(
      W.leaf(present, nullable = true, Vector((W.ints(Vector(0, 2, 1, 0)), 4))),
    )
    val fields = Vector(W.fieldWithDictionary("name", true, 5, W.emptyType(), 0L, 32))
    val schema = Vector(ColumnField("name", ColumnKind.Utf8))
    val expected = Vector(
      Vector(Cell.Utf8("alpha")),
      Vector(Cell.Utf8("gamma")),
      Vector(Cell.Utf8("beta")),
      Vector(Cell.Utf8("alpha")),
    )
    expect(
      W.streamFileWithDictionary(fields, dictionary, 4, leaves),
      schema,
      expected,
    )
  }

  test("multiple record batches and timestamp units") {
    val schema = Vector(ColumnField("ts", ColumnKind.Timestamp))
    val msFields = Vector(W.field("ts", true, 10, W.timestampType(1)))
    val ms = W.leaf(Vector(true), nullable = true, Vector((W.longs(Vector(1812318245000L)), 8)))
    val ms2 = W.leaf(Vector(true), nullable = true, Vector((W.longs(Vector(1812318246000L)), 8)))
    expect(
      W.streamFileWithBatches(msFields, Vector((1, Vector(ms)), (1, Vector(ms2)))),
      schema,
      Vector(Vector(Cell.Timestamp(1812318245000000L)), Vector(Cell.Timestamp(1812318246000000L))),
    )
    val sFields = Vector(W.field("ts", true, 10, W.timestampType(0)))
    val s = W.leaf(Vector(true), nullable = true, Vector((W.longs(Vector(1812318245L)), 8)))
    expect(
      W.streamFileWithBody(sFields, 1, Vector(s)),
      schema,
      Vector(Vector(Cell.Timestamp(1812318245000000L))),
    )
  }

  test("fixed-size binary uuid and sliced utf8 offsets") {
    val present = Vector(true, true)
    val uuidBytes = W.longs(
      Vector(0x0123456789abcdefL, 0xfedcba9876543210L, 0x1111222233334444L, 0x5555666677778888L),
    )
    val leaves = Vector(
      W.leaf(present, nullable = true, Vector((uuidBytes, 16))),
      W.leaf(
        present,
        nullable = true,
        Vector((W.ints(Vector(3, 8, 12)), 4), (W.bytesOf("XYZalphabetabeta"), 1)),
      ),
    )
    val fields = Vector(
      W.field("id", true, 6, W.fixedType(16)),
      W.field("name", true, 5, W.emptyType()),
    )
    val schema = Vector(
      ColumnField("id", ColumnKind.Uuid),
      ColumnField("name", ColumnKind.Utf8),
    )
    val expected = Vector(
      Vector(Cell.Uuid(0x0123456789abcdefL, 0xfedcba9876543210L), Cell.Utf8("alpha")),
      Vector(Cell.Uuid(0x1111222233334444L, 0x5555666677778888L), Cell.Utf8("beta")),
    )
    expect(W.streamFileWithBody(fields, 2, leaves), schema, expected)
  }

  test("unsupported types refuse by name and truncated input fails by name") {
    val unsigned = W.field("u", true, 2, W.intType(32, false))
    val unsignedFile = W.streamFileWithBody(
      Vector(unsigned),
      1,
      Vector(W.leaf(Vector(true), nullable = true, Vector((W.ints(Vector(1)), 4)))),
    )
    val failure = intercept[com.ewoodbury.scarlet.arrow.internal.ArrowFailure](
      ArrowReader.read(writeFile(unsignedFile), Vector(ColumnField("u", ColumnKind.Int32))),
    )
    assert(failure.getMessage.contains("Uint32"))
    val list = W.field("xs", true, 12, W.emptyType())
    val listFile = W.streamFileWithBody(
      Vector(list),
      0,
      Vector(W.leaf(Vector.empty, nullable = true, Vector((W.ints(Vector.empty), 4)))),
    )
    intercept[com.ewoodbury.scarlet.arrow.internal.ArrowFailure](
      ArrowReader.read(writeFile(listFile), Vector(ColumnField("xs", ColumnKind.Utf8))),
    )
    val good = W.streamFileWithBody(
      Vector(W.field("i", true, 2, W.intType(32, true))),
      1,
      Vector(W.leaf(Vector(true), nullable = true, Vector((W.ints(Vector(7)), 4)))),
    )
    val truncated = good.dropRight(12)
    intercept[com.ewoodbury.scarlet.arrow.internal.ArrowFailure](
      ArrowReader.read(writeFile(truncated), Vector(ColumnField("i", ColumnKind.Int32))),
    )
  }

  test("empty result and schema mismatch refuse by name") {
    val schema = Vector(ColumnField("i", ColumnKind.Int32))
    val fields = Vector(W.field("i", true, 2, W.intType(32, true)))
    val leaves = Vector(W.leaf(Vector.empty, nullable = true, Vector((W.ints(Vector.empty), 4))))
    val bytes = W.streamFileWithBody(fields, 0, leaves)
    assert(cellsOf(ArrowReader.read(writeFile(bytes), schema)).isEmpty)
    val wrong = Vector(ColumnField("i", ColumnKind.Int64))
    assertThrows[com.ewoodbury.scarlet.arrow.internal.ArrowFailure](
      ArrowReader.read(writeFile(bytes), wrong),
    )
    assertThrows[com.ewoodbury.scarlet.arrow.internal.ArrowFailure](
      ArrowReader.read(Path.of("/nonexistent/x.arrow"), schema),
    )
  }
