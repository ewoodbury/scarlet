package com.ewoodbury.scarlet.parquet

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.parquet.internal.*

class TestParquetDoubleBounds extends AnyFlatSpec with Matchers:

  private val schema = Vector(ColumnField("score", ColumnKind.Float64))
  private val stats = Vector(ColumnStatistics("score", 10L, Some(0L), None, None))
  private val bounds = Vector(ParquetPredicateEval.DoubleBound("score", Some(1.5), Some(9.5)))

  private def may(op: TableCompareOp, value: Double): Boolean =
    ParquetPredicateEval.groupMayMatch(
      TablePredicate.Compare("score", op, Cell.Float64(value)),
      schema,
      stats,
      Vector.empty,
      bounds,
    )

  "double bounds" should "prune groups disjoint from every comparison" in {
    may(TableCompareOp.Gt, 9.5) shouldBe false
    may(TableCompareOp.Gt, 9.4) shouldBe true
    may(TableCompareOp.Ge, 9.5) shouldBe true
    may(TableCompareOp.Ge, 9.6) shouldBe false
    may(TableCompareOp.Lt, 1.5) shouldBe false
    may(TableCompareOp.Lt, 1.6) shouldBe true
    may(TableCompareOp.Le, 1.5) shouldBe true
    may(TableCompareOp.Le, 1.4) shouldBe false
    may(TableCompareOp.Eq, 9.5) shouldBe true
    may(TableCompareOp.Eq, 9.6) shouldBe false
    may(TableCompareOp.Eq, 5.0) shouldBe true
    may(TableCompareOp.Ne, 5.0) shouldBe true
  }

  it should "keep groups when a bound is missing, NaN, or the group is all-null" in {
    ParquetPredicateEval.groupMayMatch(
      TablePredicate.Compare("score", TableCompareOp.Gt, Cell.Float64(100.0)),
      schema,
      stats,
      Vector.empty,
      Vector.empty,
    ) shouldBe true
    ParquetPredicateEval.groupMayMatch(
      TablePredicate.Compare("score", TableCompareOp.Gt, Cell.Float64(100.0)),
      schema,
      stats,
      Vector.empty,
      Vector(ParquetPredicateEval.DoubleBound("score", Some(Double.NaN), Some(9.5))),
    ) shouldBe true
    ParquetPredicateEval.groupMayMatch(
      TablePredicate.Compare("score", TableCompareOp.Gt, Cell.Float64(100.0)),
      schema,
      Vector(ColumnStatistics("score", 10L, Some(10L), None, None)),
      Vector.empty,
      bounds,
    ) shouldBe false
  }

  it should "prune Float32 columns and combine with And/Or" in {
    val floatSchema = Vector(ColumnField("f", ColumnKind.Float32))
    val floatStats = Vector(ColumnStatistics("f", 4L, Some(0L), None, None))
    val floatBounds = Vector(ParquetPredicateEval.DoubleBound("f", Some(1.0), Some(2.0)))
    ParquetPredicateEval.groupMayMatch(
      TablePredicate.Compare("f", TableCompareOp.Lt, Cell.Float32(1.0f)),
      floatSchema,
      floatStats,
      Vector.empty,
      floatBounds,
    ) shouldBe false
    val both = TablePredicate.And(
      TablePredicate.Compare("score", TableCompareOp.Gt, Cell.Float64(100.0)),
      TablePredicate.Compare("score", TableCompareOp.Lt, Cell.Float64(200.0)),
    )
    ParquetPredicateEval.groupMayMatch(both, schema, stats, Vector.empty, bounds) shouldBe false
    val either = TablePredicate.Or(
      TablePredicate.Compare("score", TableCompareOp.Gt, Cell.Float64(100.0)),
      TablePredicate.Compare("score", TableCompareOp.Eq, Cell.Float64(5.0)),
    )
    ParquetPredicateEval.groupMayMatch(either, schema, stats, Vector.empty, bounds) shouldBe true
  }

  "ParquetMeta.statDouble" should "decode little-endian double and float bounds, rejecting NaN" in {
    val doubleBytes = java.util.Arrays.copyOf(
      java.nio.ByteBuffer
        .allocate(8)
        .order(java.nio.ByteOrder.LITTLE_ENDIAN)
        .putDouble(3.25)
        .array(),
      8,
    )
    ParquetMeta.statDouble(ParquetFormat.TypeDouble, doubleBytes) shouldBe Some(3.25)
    val nanBytes = java.util.Arrays.copyOf(
      java.nio.ByteBuffer
        .allocate(8)
        .order(java.nio.ByteOrder.LITTLE_ENDIAN)
        .putDouble(Double.NaN)
        .array(),
      8,
    )
    ParquetMeta.statDouble(ParquetFormat.TypeDouble, nanBytes) shouldBe Option.empty[Double]
    val floatBytes = java.util.Arrays.copyOf(
      java.nio.ByteBuffer
        .allocate(4)
        .order(java.nio.ByteOrder.LITTLE_ENDIAN)
        .putFloat(2.5f)
        .array(),
      4,
    )
    ParquetMeta.statDouble(ParquetFormat.TypeFloat, floatBytes) shouldBe Some(2.5)
    ParquetMeta.statDouble(ParquetFormat.TypeInt32, Array[Byte](1, 2, 3, 4)) shouldBe
      Option.empty[Double]
    ParquetMeta.statDouble(ParquetFormat.TypeDouble, Array[Byte](1, 2)) shouldBe
      Option.empty[Double]
  }
