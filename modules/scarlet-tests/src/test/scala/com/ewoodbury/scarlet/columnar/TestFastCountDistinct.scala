package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, WideColumns, WideInput}

/**
 * Fast grouped and ungrouped `COUNT(DISTINCT)`: primitive and dictionary-code sets, canonical ids
 * for binary and uuid values, wide group keys including null groups, zero-count groups, and the
 * existing refusals for unsupported kinds.
 */
final class TestFastCountDistinct extends AnyFlatSpec with Matchers:

  private val binaryKind = ColumnKind.Binary
  private val uuidKind = ColumnKind.Uuid

  "ungrouped count" should "count distinct binary and uuid values with nulls, empty values, and multiple batches" in {
    val binA = Array[Byte](1, 2)
    val binB = Array[Byte](2, 1)
    val binC = Array[Byte](1)
    val empty = Array.empty[Byte]
    val binaryBatches = Vector(
      batch(Vector(binaryColumn(Vector(Some(binA), Some(empty), Some(binA), None)))),
      batch(Vector(binaryColumn(Vector(Some(binB), Some(empty), Some(binC), None)))),
      batch(Vector(binaryColumn(Vector(None, None)))),
      batch(Vector(binaryColumn(Vector.empty))),
    )
    WideDistinct.count(binaryBatches, 0, binaryKind) shouldBe 4L
    val u1 = (1L, 2L)
    val u2 = (2L, 1L)
    val u3 = (0L, 0L)
    val uuidBatches = Vector(
      batch(Vector(uuidColumn(Vector(Some(u1), Some(u2), Some(u1), None)))),
      batch(Vector(uuidColumn(Vector(Some(u2), Some(u3), None)))),
      batch(Vector(uuidColumn(Vector(None, None)))),
    )
    WideDistinct.count(uuidBatches, 0, uuidKind) shouldBe 3L
  }

  it should "grow binary and uuid tables across high cardinality duplicates" in {
    val binaries = (0 until 3000).map { index =>
      Some(Array((index & 0xff).toByte, ((index >>> 8) & 0xff).toByte, (index % 7).toByte))
    }
    val binaryBatches = Vector(
      batch(Vector(binaryColumn(binaries.toVector))),
      batch(Vector(binaryColumn(binaries.reverse.toVector))),
    )
    WideDistinct.count(binaryBatches, 0, binaryKind) shouldBe 3000L
    val uuids = (0 until 2000).map(index => Some((index.toLong, index.toLong * 31L + 7L)))
    val uuidBatches = Vector(
      batch(Vector(uuidColumn(uuids.toVector))),
      batch(Vector(uuidColumn(uuids.reverse.toVector))),
    )
    WideDistinct.count(uuidBatches, 0, uuidKind) shouldBe 2000L
  }

  "grouped count" should "keep a null binary key group and zero-count groups" in {
    val a = Array[Byte](1)
    val b = Array[Byte](2)
    val c = Array[Byte](3)
    val empty = Array.empty[Byte]
    val u1 = (1L, 1L)
    val u2 = (2L, 2L)
    val u3 = (3L, 3L)
    val fields = Vector(
      ColumnField("b", binaryKind),
      ColumnField("u", uuidKind),
    )
    val inputs = Vector(
      batch(
        Vector(
          binaryColumn(Vector(Some(a), Some(b), Some(a), None, Some(empty))),
          uuidColumn(Vector(Some(u1), None, Some(u2), Some(u2), None)),
        ),
      ),
      batch(
        Vector(
          binaryColumn(Vector(Some(a), None, Some(b))),
          uuidColumn(Vector(Some(u3), Some(u2), Some(u1))),
        ),
      ),
    )
    val grouped = batch(
      Vector(binaryColumn(Vector(Some(a), Some(b), None, Some(empty), Some(c)))),
    )
    attached(grouped, inputs, fields, key = 0, key2 = None, distinct = 1) shouldBe
      Vector(3L, 1L, 1L, 0L, 0L)
  }

  it should "count two wide keys and dictionary-coded string values across batches" in {
    val a = Array[Byte](10, 20)
    val b = Array[Byte](30)
    val u1 = (1L, 2L)
    val u2 = (2L, 1L)
    val fields = Vector(
      ColumnField("b", binaryKind),
      ColumnField("u", uuidKind),
      ColumnField("s", ColumnKind.Utf8),
    )
    val firstText = dictUtf8(
      Array("x", "y"),
      Array(0, 1, 0, 0, 1, 0),
      Array(true, true, true, true, true, false),
    )
    val secondText = dictUtf8(
      Array("y", "x", "unused"),
      Array(0, 1, 1, 2),
      Array(true, true, true, true),
    )
    val inputs = Vector(
      batch(
        Vector(
          binaryColumn(Vector(Some(a), Some(a), Some(b), None, Some(a), Some(a))),
          uuidColumn(Vector(Some(u1), Some(u1), Some(u2), None, None, Some(u1))),
          firstText,
        ),
      ),
      batch(
        Vector(
          binaryColumn(Vector(Some(a), Some(b), None, Some(a))),
          uuidColumn(Vector(Some(u1), Some(u2), Some(u1), None)),
          secondText,
        ),
      ),
    )
    val grouped = batch(
      Vector(
        binaryColumn(Vector(Some(a), Some(b), None, Some(a), None)),
        uuidColumn(Vector(Some(u1), Some(u2), None, None, Some(u1))),
      ),
    )
    attached(grouped, inputs, fields, key = 0, key2 = Some(1), distinct = 2) shouldBe
      Vector(2L, 1L, 1L, 2L, 1L)
  }

  it should "count a wide distinct value under an int key and drop null keys" in {
    val a = Array[Byte](1, 2)
    val b = Array[Byte](3)
    val u1 = (5L, 6L)
    val u2 = (7L, 8L)
    val fields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("b", binaryKind),
    )
    val binaryInputs = Vector(
      batch(
        Vector(
          int32(Array(1, 1, 2, 2, 0)),
          binaryColumn(Vector(Some(a), Some(a), None, None, Some(b))),
        ),
      ),
      batch(
        Vector(
          int32(Array(1, 2)),
          binaryColumn(Vector(Some(b), Some(a))),
        ),
      ),
    )
    val groupedBinary = batch(Vector(int32(Array(1, 2))))
    attached(groupedBinary, binaryInputs, fields, key = 0, key2 = None, distinct = 1) shouldBe
      Vector(2L, 1L)
    val uuidFields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("u", uuidKind),
    )
    val uuidInputs = Vector(
      batch(
        Vector(
          int32(Array(1, 1, 2, 2, 3)),
          uuidColumn(Vector(Some(u1), Some(u1), Some(u2), None, None)),
        ),
      ),
    )
    val groupedUuid = batch(Vector(int32(Array(1, 2, 3))))
    attached(groupedUuid, uuidInputs, uuidFields, key = 0, key2 = None, distinct = 1) shouldBe
      Vector(1L, 1L, 0L)
  }

  "primitive kinds" should "count grouped and ungrouped with nulls and empty input" in {
    val keys = int32(Array(1, 1, 2, 2, 0))
    val present = Array(true, true, true, false, true)
    val cases: Vector[(ColumnKind, Column, Long)] = Vector(
      (ColumnKind.Int32, int32(Array(5, 5, 7, 0, 9), present), 3L),
      (ColumnKind.Int64, int64(Array(5L, 5L, 7L, 0L, 9L), present), 3L),
      (ColumnKind.Date, dates(Array(10, 10, 12, 0, 14), present), 3L),
      (ColumnKind.Timestamp, timestamps(Array(100L, 100L, 200L, 0L, 300L), present), 3L),
      (ColumnKind.Time, times(Array(1L, 1L, 2L, 0L, 3L), present), 3L),
    )
    cases.foreach { (kind, values, expected) =>
      val input = batch(Vector(keys, values))
      val fields = Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", kind))
      WideDistinct.count(Seq(input), 1, kind) shouldBe expected
      val grouped = batch(Vector(int32(Array(1, 2))))
      attached(grouped, Seq(input), fields, key = 0, key2 = None, distinct = 1) shouldBe
        Vector(1L, 1L)
    }
    val empty = batch(Vector(int32(Array.empty[Int])))
    val emptyInput = batch(
      Vector(
        int32(Array.empty[Int]),
        int32(Array.empty[Int]),
      ),
    )
    WideDistinct.count(Seq(emptyInput), 1, ColumnKind.Int32) shouldBe 0L
    val fields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("v", ColumnKind.Int32),
    )
    attached(batch(Vector(int32(Array(1)))), Seq(emptyInput), fields, 0, None, 1) shouldBe
      Vector(0L)
    val _ = empty
  }

  "string values and keys" should "use canonical ids across dictionaries and plain encoded input" in {
    val plain = batch(
      Vector(plainStrings(Array(Some(""), Some("é"), Some("e\u0301"), Some("é"), None, Some("")))),
    )
    WideDistinct.count(Seq(plain), 0, ColumnKind.Utf8) shouldBe 3L
    val coded = batch(
      Vector(
        dictUtf8(
          Array("é", "e\u0301", "unused", ""),
          Array(3, 0, 1, 0, 0, 3),
          Array(true, true, true, true, false, true),
        ),
      ),
    )
    WideDistinct.count(Seq(coded), 0, ColumnKind.Utf8) shouldBe 3L
    val fields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("s", ColumnKind.Utf8),
    )
    val codedInputs = Vector(
      batch(
        Vector(
          int32(Array(1, 1, 1, 2, 2)),
          dictUtf8(
            Array("a", "b", "unused"),
            Array(0, 1, 0, 0, 1),
            Array(true, true, true, true, false),
          ),
        ),
      ),
      batch(
        Vector(
          int32(Array(1, 2, 2)),
          dictUtf8(
            Array("b", "a"),
            Array(0, 1, 1),
            Array(true, true, true),
          ),
        ),
      ),
    )
    val plainInputs = Vector(
      batch(
        Vector(
          int32(Array(1, 1, 1, 2, 2)),
          plainStrings(Array(Some("a"), Some("b"), Some("a"), Some("a"), None)),
        ),
      ),
      batch(
        Vector(
          int32(Array(1, 2, 2)),
          plainStrings(Array(Some("b"), Some("a"), Some("a"))),
        ),
      ),
    )
    val grouped = batch(Vector(int32(Array(1, 2))))
    attached(grouped, codedInputs, fields, 0, None, 1) shouldBe Vector(2L, 1L)
    attached(grouped, plainInputs, fields, 0, None, 1) shouldBe Vector(2L, 1L)
  }

  "unsupported kinds" should "keep the existing float refusal including negative zero and NaN" in {
    val floatBatch = batch(
      Vector(
        float64(Array(0.0, -0.0, Double.NaN)),
      ),
    )
    val thrown = intercept[IllegalArgumentException] {
      val _ = WideDistinct.count(Seq(floatBatch), 0, ColumnKind.Float64)
    }
    thrown.getMessage should include("distinct of Float64 is not supported")
    val fields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("f", ColumnKind.Float64),
    )
    val grouped = batch(Vector(int32(Array(1))))
    val input = batch(Vector(int32(Array(1)), float64(Array(0.0))))
    val attachedThrown = intercept[IllegalArgumentException] {
      val _ = attached(grouped, Seq(input), fields, 0, None, 1)
    }
    attachedThrown.getMessage should include("distinct of Float64 is not supported")
  }

  private def attached(
      grouped: ColumnBatch,
      inputs: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      key: Int,
      key2: Option[Int],
      distinct: Int,
  ): Vector[Long] =
    val result = WideDistinct.attach(grouped, inputs, fields, key, key2, distinct)
    result.columns.lastOption match
      case Some(column: Int64Column) =>
        (0 until result.length).toVector.map(row => column.values(row))
      case other => fail(s"distinct count column $other")

  private def batch(columns: Vector[Column]): ColumnBatch =
    val width = columns.headOption.map(_.length).getOrElse(0)
    new ColumnBatch(columns.map(_.logicalType), columns, width)

  private def int32(values: Array[Int], present: Array[Boolean] = Array.empty): Int32Column =
    val flags = if present.isEmpty then Array.fill(values.length)(true) else present
    Int32Column.of(values, Validity.pack(values.length, row => flags(row)), values.length)

  private def int64(values: Array[Long], present: Array[Boolean]): Int64Column =
    Int64Column.of(values, Validity.pack(values.length, row => present(row)), values.length)

  private def dates(values: Array[Int], present: Array[Boolean]): DateColumn =
    DateColumn.of(values, Validity.pack(values.length, row => present(row)), values.length)

  private def timestamps(values: Array[Long], present: Array[Boolean]): TimestampColumn =
    TimestampColumn.of(values, Validity.pack(values.length, row => present(row)), values.length)

  private def times(values: Array[Long], present: Array[Boolean]): TimeColumn =
    TimeColumn.of(values, Validity.pack(values.length, row => present(row)), values.length)

  private def float64(values: Array[Double]): Float64Column =
    Float64Column.of(values, Validity.allValid(values.length), values.length)

  private def dictUtf8(
      dictionary: Array[String],
      codes: Array[Int],
      present: Array[Boolean],
  ): DictUtf8Column =
    DictUtf8Column.of(
      dictionary,
      codes,
      Validity.pack(codes.length, row => present(row)),
      codes.length,
    )

  private def plainStrings(values: Array[Option[String]]): Column =
    val present = values.map(_.isDefined)
    val texts = values.map(_.getOrElse(""))
    val encoded =
      WideBatch.encode(WideColumns(Vector(WideInput.nullableStrings("s", texts, present))))
    encoded.columns.headOption.getOrElse(fail("plain string batch has no column"))

  private def binaryColumn(values: Vector[Option[Array[Byte]]]): BinaryColumn =
    val offsets = new Array[Int](values.length + 1)
    values.zipWithIndex.foreach { (value, index) =>
      offsets(index + 1) = offsets(index) + value.map(_.length).getOrElse(0)
    }
    val bytes = new Array[Byte](offsets(values.length))
    values.zipWithIndex.foreach { (value, index) =>
      value.foreach(chunk => System.arraycopy(chunk, 0, bytes, offsets(index), chunk.length))
    }
    val present = values.map(_.isDefined).toArray
    BinaryColumn.of(
      offsets,
      bytes,
      Validity.pack(values.length, row => present(row)),
      values.length,
    )

  private def uuidColumn(values: Vector[Option[(Long, Long)]]): UuidColumn =
    val msbs = new Array[Long](values.length)
    val lssbs = new Array[Long](values.length)
    val present = values.map(_.isDefined).toArray
    values.zipWithIndex.foreach {
      case (Some((msb, lsb)), index) =>
        msbs(index) = msb
        lssbs(index) = lsb
      case (None, _) => ()
    }
    UuidColumn.of(msbs, lssbs, Validity.pack(values.length, row => present(row)), values.length)

end TestFastCountDistinct
