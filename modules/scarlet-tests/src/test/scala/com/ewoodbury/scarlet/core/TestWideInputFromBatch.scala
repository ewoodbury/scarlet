package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.{DecimalRules, WideColumns, WideInput}

/** Parity of the unboxed `WideInput.fromBatch` path against the cell path for every kind. */
class TestWideInputFromBatch extends AnyFlatSpec with Matchers:

  private val present = Array(true, false, true)

  private def inputs: Vector[WideInput] = Vector(
    WideInput.nullableInts("i32", Array(1, 0, 3), present),
    WideInput.nullableLongs("i64", Array(10L, 0L, 30L), present),
    WideInput.nullableDoubles("f64", Array(Double.NaN, 0.0, -0.0), present),
    WideInput.nullableFloats("f32", Array(1.5f, 0.0f, -0.0f), present),
    WideInput.nullableBools("b", Array(true, false, false), present),
    WideInput.nullableStrings("s", Array("a", "", "c"), present),
    WideInput.nullableDecimals("dec", 10, 2, Array(100L, 0L, 300L), present),
    WideInput.nullableDates("d", Array(1, 0, 3), present),
    WideInput.nullableTimestamps("ts", Array(10L, 0L, 30L), present),
    WideInput.nullableTimes("tm", Array(10L, 0L, 30L), present),
    WideInput.nullableBinaries(
      "bin",
      Array(BinaryBytes(Array[Byte](1)), BinaryBytes.empty, BinaryBytes(Array[Byte](3))),
      present,
    ),
    WideInput.nullableUuids("u", Array(1L, 0L, 3L), Array(10L, 0L, 30L), present),
  )

  "fromBatch" should "rebuild every kind with the same rows as the cell path" in {
    val batch = ColumnarBatch.ofInputs(inputs)
    inputs.zipWithIndex.foreach { (input, ordinal) =>
      val field = batch.fields.lift(ordinal).getOrElse(fail("missing field"))
      val rebuilt = WideInput.fromBatch(field, batch, ordinal)
      rebuilt shouldBe defined
      val rows = WideColumns(Vector(rebuilt.get)).rows
      val expected = WideColumns(Vector(input)).rows
      // Row 0 of the Float64 column is NaN, which never equals itself; its bits are
      // checked in the dedicated payload test below.
      if ordinal == 2 then rows.drop(1) shouldBe expected.drop(1)
      else rows shouldBe expected
      rows.lift(1).map(_.cells) shouldBe Some(Vector(Cell.Null))
    }
  }

  it should "preserve NaN and -0.0 payloads exactly" in {
    val batch = ColumnarBatch.ofInputs(inputs)
    val doubles = WideColumns(
      Vector(
        WideInput.fromBatch(batch.fields.lift(2).getOrElse(fail("missing field")), batch, 2).get,
      ),
    ).rows
    doubles.lift(0).flatMap(_.cells.headOption) match
      case Some(Cell.Float64(value)) =>
        java.lang.Double.doubleToRawLongBits(value) shouldBe
          java.lang.Double.doubleToRawLongBits(Double.NaN)
      case other => fail(s"expected Float64, got $other")
    doubles.lift(2).flatMap(_.cells.headOption) match
      case Some(Cell.Float64(value)) =>
        java.lang.Double.doubleToRawLongBits(value) shouldBe
          java.lang.Double.doubleToRawLongBits(-0.0)
      case other => fail(s"expected Float64, got $other")
    val floats = WideColumns(
      Vector(
        WideInput.fromBatch(batch.fields.lift(3).getOrElse(fail("missing field")), batch, 3).get,
      ),
    ).rows
    floats.lift(2).flatMap(_.cells.headOption) match
      case Some(Cell.Float32(value)) =>
        java.lang.Float.floatToRawIntBits(value) shouldBe
          java.lang.Float.floatToRawIntBits(-0.0f)
      case other => fail(s"expected Float32, got $other")
  }

  it should "decline a wrong kind and an out-of-range ordinal" in {
    val batch = ColumnarBatch.ofInputs(inputs)
    WideInput.fromBatch(ColumnField("x", ColumnKind.Utf8), batch, 0).isEmpty shouldBe true
    WideInput
      .fromBatch(batch.fields.lift(0).getOrElse(fail("missing field")), batch, inputs.size)
      .isEmpty shouldBe true
    WideInput
      .fromBatch(batch.fields.lift(0).getOrElse(fail("missing field")), batch, -1)
      .isEmpty shouldBe true
  }

  "decimal validation" should "accept the 18-digit boundary and refuse past it" in {
    val limit = 1000000000000000000L
    DecimalRules.fits(limit - 1L, 18) shouldBe true
    DecimalRules.fits(-(limit - 1L), 18) shouldBe true
    DecimalRules.fits(limit, 18) shouldBe false
    DecimalRules.fits(-limit, 18) shouldBe false
    DecimalRules.fits(0L, 1) shouldBe true
    intercept[IllegalArgumentException] {
      DecimalRules.fits(1L, 19)
    }.getMessage should include("decimal precision 19")
    val accepted = WideInput.nullableDecimals(
      "d",
      18,
      2,
      Array(limit - 1L, 0L, -(limit - 1L)),
      Array(true, false, true),
    )
    WideColumns(Vector(accepted)).rows.map(_.cells) shouldBe Vector(
      Vector(Cell.Decimal(18, 2, limit - 1L)),
      Vector(Cell.Null),
      Vector(Cell.Decimal(18, 2, -(limit - 1L))),
    )
    intercept[IllegalArgumentException] {
      WideInput.nullableDecimals("d", 18, 2, Array(limit), Array(true))
    }.getMessage should include("decimal value does not fit precision 18")
    intercept[IllegalArgumentException] {
      WideInput.ownedNullableDecimals("d", 18, 2, Array(-limit), Array(true))
    }.getMessage should include("decimal value does not fit precision 18")
    val withAbsent = WideInput.nullableDecimals(
      "d",
      18,
      2,
      Array(limit, 0L),
      Array(false, true),
    )
    WideColumns(Vector(withAbsent)).rows.map(_.cells) shouldBe Vector(
      Vector(Cell.Null),
      Vector(Cell.Decimal(18, 2, 0L)),
    )
  }

  "allNull" should "fill every kind with nulls" in {
    val fields = Vector(
      ColumnField("i32", ColumnKind.Int32),
      ColumnField("i64", ColumnKind.Int64),
      ColumnField("f64", ColumnKind.Float64),
      ColumnField("f32", ColumnKind.Float32),
      ColumnField("b", ColumnKind.Bool),
      ColumnField("s", ColumnKind.Utf8),
      ColumnField("dec", ColumnKind.Decimal(10, 2)),
      ColumnField("d", ColumnKind.Date),
      ColumnField("ts", ColumnKind.Timestamp),
      ColumnField("tm", ColumnKind.Time),
      ColumnField("bin", ColumnKind.Binary),
      ColumnField("u", ColumnKind.Uuid),
    )
    fields.foreach { field =>
      WideColumns(Vector(WideInput.allNull(field, 3))).rows.map(_.cells) shouldBe
        Vector.fill(3)(Vector(Cell.Null))
    }
  }

  "ownedDecimals" should "validate dense values across unrolled blocks" in {
    val limit = DecimalRules.pow10(18)
    val accepted = WideInput.ownedDecimals(
      "d",
      18,
      2,
      Array(limit - 1L, 0L, -(limit - 1L), 5L, -5L),
    )
    WideColumns(Vector(accepted)).rows.map(_.cells) shouldBe Vector(
      Vector(Cell.Decimal(18, 2, limit - 1L)),
      Vector(Cell.Decimal(18, 2, 0L)),
      Vector(Cell.Decimal(18, 2, -(limit - 1L))),
      Vector(Cell.Decimal(18, 2, 5L)),
      Vector(Cell.Decimal(18, 2, -5L)),
    )
    intercept[IllegalArgumentException] {
      WideInput.ownedDecimals("d", 18, 2, Array(1L, 2L, 3L, 4L, limit))
    }.getMessage should include("decimal value does not fit precision 18")
    intercept[IllegalArgumentException] {
      WideInput.ownedDecimals("d", 18, 2, Array(1L, 2L, 3L, -limit))
    }.getMessage should include("decimal value does not fit precision 18")
  }
