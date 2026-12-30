package com.ewoodbury.scarlet.columnar

import scala.collection.immutable.ArraySeq

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/** Assignment 771: primitive `BatchCodec` decodes return unboxed `ArraySeq` results. */
class TestBatchCodecPrimitiveDecode771 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def afterEach(): Unit =
    ColumnMetrics.restore(NoOpSink)
    ()

  "decodeInts" should "return an unboxed sequence equal to the input" in {
    val decoded = BatchCodec.decodeInts(BatchCodec.ints(Seq(1, -2, 0, Int.MinValue)))
    decoded shouldBe Seq(1, -2, 0, Int.MinValue)
    decoded shouldBe a[ArraySeq.ofInt]
  }

  "decodeLongs" should "return an unboxed sequence equal to the input" in {
    val decoded =
      BatchCodec.decodeLongs(BatchCodec.longs(Seq(1L, -2L, Long.MinValue, Long.MaxValue)))
    decoded shouldBe Seq(1L, -2L, Long.MinValue, Long.MaxValue)
    decoded shouldBe a[ArraySeq.ofLong]
  }

  "decodeFloat64s" should "return an unboxed sequence equal to the input" in {
    val decoded = BatchCodec.decodeFloat64s(BatchCodec.float64s(Seq(1.5, -0.25, 0.0, -0.0)))
    decoded shouldBe Seq(1.5, -0.25, 0.0, -0.0)
    decoded shouldBe a[ArraySeq.ofDouble]
  }

  "decodeBools" should "return an unboxed sequence equal to the input" in {
    val decoded = BatchCodec.decodeBools(BatchCodec.bools(Seq(true, false, true)))
    decoded shouldBe Seq(true, false, true)
    decoded shouldBe a[ArraySeq.ofBoolean]
  }

  it should "decode empty batches as empty unboxed sequences" in {
    BatchCodec.decodeInts(BatchCodec.ints(Seq.empty[Int])) shouldBe Seq.empty[Int]
    BatchCodec.decodeInts(BatchCodec.ints(Seq.empty[Int])) shouldBe a[ArraySeq.ofInt]
    BatchCodec.decodeLongs(BatchCodec.longs(Seq.empty[Long])) shouldBe Seq.empty[Long]
    BatchCodec.decodeLongs(BatchCodec.longs(Seq.empty[Long])) shouldBe a[ArraySeq.ofLong]
    BatchCodec.decodeFloat64s(BatchCodec.float64s(Seq.empty[Double])) shouldBe Seq.empty[Double]
    BatchCodec.decodeFloat64s(BatchCodec.float64s(Seq.empty[Double])) shouldBe a[ArraySeq.ofDouble]
    BatchCodec.decodeBools(BatchCodec.bools(Seq.empty[Boolean])) shouldBe Seq.empty[Boolean]
    BatchCodec.decodeBools(BatchCodec.bools(Seq.empty[Boolean])) shouldBe a[ArraySeq.ofBoolean]
  }

  it should "honor maxRows as a prefix for all four primitive kinds" in {
    BatchCodec.decodeInts(BatchCodec.ints(Seq(4, 3, 2, 1)), 2) shouldBe Seq(4, 3)
    BatchCodec.decodeLongs(BatchCodec.longs(Seq(4L, 3L, 2L, 1L)), 3) shouldBe Seq(4L, 3L, 2L)
    BatchCodec.decodeFloat64s(BatchCodec.float64s(Seq(4.0, 3.0, 2.0)), 1) shouldBe Seq(4.0)
    BatchCodec.decodeBools(BatchCodec.bools(Seq(true, false, true)), 2) shouldBe Seq(true, false)
  }

  it should "not check a null past the maxRows prefix" in {
    BatchCodec.decodeInts(BatchCodec.nullableInts(Seq(Some(4), None)), 1) shouldBe Seq(4)
    BatchCodec.decodeLongs(BatchCodec.nullableLongs(Seq(Some(4L), None)), 1) shouldBe Seq(4L)
    BatchCodec.decodeFloat64s(BatchCodec.nullableFloat64s(Seq(Some(4.0), None)), 1) shouldBe
      Seq(4.0)
    BatchCodec.decodeBools(BatchCodec.nullableBools(Seq(Some(true), None)), 1) shouldBe Seq(true)
  }

  it should "refuse a null with the same message as before" in {
    val thrownInts = intercept[IllegalArgumentException] {
      BatchCodec.decodeInts(BatchCodec.nullableInts(Seq(Some(4), None)))
    }
    thrownInts.getMessage should include("null Int32 at row 1")
    val thrownLongs = intercept[IllegalArgumentException] {
      BatchCodec.decodeLongs(BatchCodec.nullableLongs(Seq(Some(4L), None)))
    }
    thrownLongs.getMessage should include("null Int64 at row 1")
    val thrownFloats = intercept[IllegalArgumentException] {
      BatchCodec.decodeFloat64s(BatchCodec.nullableFloat64s(Seq(Some(4.0), None)))
    }
    thrownFloats.getMessage should include("null Float64 at row 1")
    val thrownBools = intercept[IllegalArgumentException] {
      BatchCodec.decodeBools(BatchCodec.nullableBools(Seq(Some(true), None)))
    }
    thrownBools.getMessage should include("null Bool at row 1")
  }
