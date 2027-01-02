package com.ewoodbury.scarlet.arrow

import java.nio.file.Files

import org.scalatest.funsuite.AnyFunSuite

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.arrow.internal.{ArrowFailure, ArrowRefused}
import com.ewoodbury.scarlet.core.internal.{Utf8Codes, WideInput}
import com.ewoodbury.scarlet.core.{BinaryBytes, Cell, ColumnField, ColumnKind, Row}

/** Round trips through the writer and the 1634 reader, for both IPC formats. */
class TestArrowWriter1635 extends AnyFunSuite:

  private val present = Array(true, false, true)

  private val schema = Vector(
    ColumnField("i32", ColumnKind.Int32),
    ColumnField("i64", ColumnKind.Int64),
    ColumnField("f32", ColumnKind.Float32),
    ColumnField("f64", ColumnKind.Float64),
    ColumnField("flag", ColumnKind.Bool),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("blob", ColumnKind.Binary),
    ColumnField("day", ColumnKind.Date),
    ColumnField("at", ColumnKind.Timestamp),
    ColumnField("tod", ColumnKind.Time),
    ColumnField("amount", ColumnKind.Decimal(10, 2)),
    ColumnField("id", ColumnKind.Uuid),
  )

  private def batch(): Vector[WideInput] =
    Vector(
      WideInput.ownedNullableInts("i32", Array(1, 0, -3), present),
      WideInput.ownedNullableLongs("i64", Array(10000000000L, 0L, -7L), present),
      WideInput.ownedNullableFloats("f32", Array(1.5f, 0f, -0.25f), present),
      WideInput.ownedNullableDoubles("f64", Array(1.5, 0.0, -0.25), present),
      WideInput.ownedNullableBools("flag", Array(true, false, true), present),
      WideInput.ownedNullableStrings(
        "name",
        Array("alpha", "", "beta"),
        present,
      ),
      WideInput.ownedNullableBinaries(
        "blob",
        Array(BinaryBytes(Array(1, 2)), BinaryBytes.empty, BinaryBytes(Array(3))),
        present,
      ),
      WideInput.ownedNullableDates("day", Array(19723, 0, -1), present),
      WideInput.ownedNullableTimestamps("at", Array(1700000000000000L, 0L, -1L), present),
      WideInput.ownedNullableTimes("tod", Array(3600000000L, 0L, 86399999999L), present),
      WideInput.ownedNullableDecimals("amount", 10, 2, Array(12345L, 0L, -99L), present),
      WideInput.ownedNullableUuids(
        "id",
        Array(0x0102030405060708L, 0L, -1L),
        Array(0x1112131415161718L, 0L, -1L),
        present,
      ),
    )

  private def secondBatch(): Vector[WideInput] =
    val p = Array(true, true)
    Vector(
      WideInput.ownedNullableInts("i32", Array(42, 43), p),
      WideInput.ownedNullableLongs("i64", Array(1L, 2L), p),
      WideInput.ownedNullableFloats("f32", Array(0.5f, 0.75f), p),
      WideInput.ownedNullableDoubles("f64", Array(0.5, 0.75), p),
      WideInput.ownedNullableBools("flag", Array(false, true), p),
      WideInput.ownedNullableStrings("name", Array("gamma", "delta"), p),
      WideInput.ownedNullableBinaries(
        "blob",
        Array(BinaryBytes(Array(9)), BinaryBytes(Array(8, 7))),
        p,
      ),
      WideInput.ownedNullableDates("day", Array(20000, 20001), p),
      WideInput.ownedNullableTimestamps("at", Array(1L, 2L), p),
      WideInput.ownedNullableTimes("tod", Array(1L, 2L), p),
      WideInput.ownedNullableDecimals("amount", 10, 2, Array(1L, 2L), p),
      WideInput.ownedNullableUuids(
        "id",
        Array(1L, 2L),
        Array(3L, 4L),
        p,
      ),
    )

  private def expected: Vector[Vector[Cell]] =
    Vector(
      Vector(
        Cell.Int32(1),
        Cell.Int64(10000000000L),
        Cell.Float32(1.5f),
        Cell.Float64(1.5),
        Cell.Bool(true),
        Cell.Utf8("alpha"),
        Cell.Binary(BinaryBytes(Array(1, 2))),
        Cell.Date(19723),
        Cell.Timestamp(1700000000000000L),
        Cell.Time(3600000000L),
        Cell.Decimal(10, 2, 12345L),
        Cell.Uuid(0x0102030405060708L, 0x1112131415161718L),
      ),
      Vector(
        Cell.Null,
        Cell.Null,
        Cell.Null,
        Cell.Null,
        Cell.Null,
        Cell.Null,
        Cell.Null,
        Cell.Null,
        Cell.Null,
        Cell.Null,
        Cell.Null,
        Cell.Null,
      ),
      Vector(
        Cell.Int32(-3),
        Cell.Int64(-7L),
        Cell.Float32(-0.25f),
        Cell.Float64(-0.25),
        Cell.Bool(true),
        Cell.Utf8("beta"),
        Cell.Binary(BinaryBytes(Array(3))),
        Cell.Date(-1),
        Cell.Timestamp(-1L),
        Cell.Time(86399999999L),
        Cell.Decimal(10, 2, -99L),
        Cell.Uuid(-1L, -1L),
      ),
    )

  private def cellsOf(dataset: Dataset[Row]): Vector[Vector[Cell]] =
    dataset.collect().map(_.cells).toVector

  test("stream round trip, all types, with nulls") {
    val path = Files.createTempFile("arrow1635-stream", ".arrow")
    ArrowWriter.writeStream(path, schema, Vector(batch()))
    assert(cellsOf(ArrowReader.read(path, schema)) == expected)
  }

  test("file round trip, all types, with nulls") {
    val path = Files.createTempFile("arrow1635-file", ".arrow")
    ArrowWriter.writeFile(path, schema, Vector(batch()))
    assert(cellsOf(ArrowReader.read(path, schema)) == expected)
  }

  test("several batches, stream and file") {
    val stream = Files.createTempFile("arrow1635-multi", ".arrow")
    ArrowWriter.writeStream(stream, schema, Vector(batch(), secondBatch()))
    assert(cellsOf(ArrowReader.read(stream, schema)).length == 5)
    val file = Files.createTempFile("arrow1635-multi", ".arrow")
    ArrowWriter.writeFile(file, schema, Vector(batch(), secondBatch()))
    assert(cellsOf(ArrowReader.read(file, schema)).length == 5)
  }

  test("empty batch, stream and file") {
    val emptyBatch = schema.map { field =>
      field.kind match
        case ColumnKind.Int32 =>
          WideInput.ownedNullableInts(field.name, Array.empty[Int], Array.empty[Boolean])
        case ColumnKind.Int64 =>
          WideInput.ownedNullableLongs(field.name, Array.empty[Long], Array.empty[Boolean])
        case ColumnKind.Float32 =>
          WideInput.ownedNullableFloats(field.name, Array.empty[Float], Array.empty[Boolean])
        case ColumnKind.Float64 =>
          WideInput.ownedNullableDoubles(field.name, Array.empty[Double], Array.empty[Boolean])
        case ColumnKind.Bool =>
          WideInput.ownedNullableBools(field.name, Array.empty[Boolean], Array.empty[Boolean])
        case ColumnKind.Utf8 =>
          WideInput.ownedNullableStrings(field.name, Array.empty[String], Array.empty[Boolean])
        case ColumnKind.Binary =>
          WideInput.ownedNullableBinaries(
            field.name,
            Array.empty[BinaryBytes],
            Array.empty[Boolean],
          )
        case ColumnKind.Date =>
          WideInput.ownedNullableDates(field.name, Array.empty[Int], Array.empty[Boolean])
        case ColumnKind.Timestamp =>
          WideInput.ownedNullableTimestamps(field.name, Array.empty[Long], Array.empty[Boolean])
        case ColumnKind.Time =>
          WideInput.ownedNullableTimes(field.name, Array.empty[Long], Array.empty[Boolean])
        case ColumnKind.Decimal(precision, scale) =>
          WideInput.ownedNullableDecimals(
            field.name,
            precision,
            scale,
            Array.empty[Long],
            Array.empty[Boolean],
          )
        case ColumnKind.Uuid =>
          WideInput.ownedNullableUuids(
            field.name,
            Array.empty[Long],
            Array.empty[Long],
            Array.empty[Boolean],
          )
        case other => throw new AssertionError(s"unexpected kind $other")
    }
    val stream = Files.createTempFile("arrow1635-empty", ".arrow")
    ArrowWriter.writeStream(stream, schema, Vector(emptyBatch))
    assert(cellsOf(ArrowReader.read(stream, schema)).isEmpty)
    val file = Files.createTempFile("arrow1635-empty", ".arrow")
    ArrowWriter.writeFile(file, schema, Vector(emptyBatch))
    assert(cellsOf(ArrowReader.read(file, schema)).isEmpty)
  }

  test("no batches: schema only, read refuses by name") {
    val stream = Files.createTempFile("arrow1635-schema", ".arrow")
    ArrowWriter.writeStream(stream, schema, Vector.empty)
    assert(ArrowReader.schema(stream) == schema)
    assertThrows[ArrowFailure](ArrowReader.read(stream, schema))
  }

  test("dictionary-encoded UTF-8 round trip") {
    val dictSchema = Vector(ColumnField("name", ColumnKind.Utf8))
    val coded = WideInput.codedText(
      "name",
      new Utf8Codes(Array(0, 1, 0, 1, 0), Array("alpha", "beta")),
      Array.empty[String],
      Array(true, true, true, true, true),
      fullyPresent = true,
    )
    val stream = Files.createTempFile("arrow1635-dict", ".arrow")
    ArrowWriter.writeStream(stream, dictSchema, Vector(Vector(coded)))
    assert(
      cellsOf(ArrowReader.read(stream, dictSchema)) == Vector(
        Vector(Cell.Utf8("alpha")),
        Vector(Cell.Utf8("beta")),
        Vector(Cell.Utf8("alpha")),
        Vector(Cell.Utf8("beta")),
        Vector(Cell.Utf8("alpha")),
      ),
    )
  }

  test("decimal over 18 digits is refused by name") {
    val wideSchema = Vector(ColumnField("amount", ColumnKind.Decimal(30, 2)))
    val batch = Vector(
      WideInput.ownedNullableDecimals("amount", 30, 2, Array(1L), Array(true)),
    )
    assertThrows[ArrowRefused](
      ArrowWriter.writeStream(
        Files.createTempFile("arrow1635-wide", ".arrow"),
        wideSchema,
        Vector(batch),
      ),
    )
  }
