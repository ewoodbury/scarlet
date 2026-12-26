package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/** Binary and uuid key matching: build chains, nulls, and wrong-kind refusals (588). */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
final class TestWideJoinMatches588 extends AnyFlatSpec with Matchers:

  private def binaryBatch(values: Seq[Option[Array[Byte]]]): ColumnBatch =
    val offsets = new Array[Int](values.size + 1)
    var total = 0
    values.zipWithIndex.foreach { case (value, row) =>
      value.foreach(bytes => total += bytes.length)
      offsets(row + 1) = total
    }
    val flat = new Array[Byte](total)
    var write = 0
    values.foreach {
      case Some(bytes) =>
        System.arraycopy(bytes, 0, flat, write, bytes.length)
        write += bytes.length
      case None => ()
    }
    val column = BinaryColumn.of(
      offsets,
      flat,
      Validity.pack(values.size, row => values.lift(row).exists(_.isDefined)),
      values.size,
    )
    new ColumnBatch(Vector(LogicalType.Binary), Vector(column), values.size)

  private def uuidBatch(values: Seq[Option[(Long, Long)]]): ColumnBatch =
    val column = UuidColumn.of(
      values.map(_.map(_._1).getOrElse(0L)).toArray,
      values.map(_.map(_._2).getOrElse(0L)).toArray,
      Validity.pack(values.size, row => values.lift(row).exists(_.isDefined)),
      values.size,
    )
    new ColumnBatch(Vector(LogicalType.Uuid), Vector(column), values.size)

  "binary matches" should "walk duplicate build keys in build order" in {
    val build = binaryBatch(
      Seq(Some(Array[Byte](1)), Some(Array[Byte](2)), Some(Array[Byte](1))),
    )
    val probe = binaryBatch(Seq(Some(Array[Byte](1)), Some(Array[Byte](3))))
    val (buildOut, probeOut, count) = WideJoinMatches.binaryMatches(probe, build, 0, 0)
    count shouldBe 2
    buildOut.toSeq shouldBe Seq(2, 0)
    probeOut.toSeq shouldBe Seq(0, 0)
  }

  it should "never match null keys and handle empty sides" in {
    val build = binaryBatch(Seq(None, Some(Array[Byte](1))))
    val probe = binaryBatch(Seq(None, Some(Array[Byte](1))))
    val (buildOut, probeOut, count) = WideJoinMatches.binaryMatches(probe, build, 0, 0)
    count shouldBe 1
    buildOut.toSeq shouldBe Seq(1)
    probeOut.toSeq shouldBe Seq(1)
    WideJoinMatches.binaryMatches(binaryBatch(Seq.empty), build, 0, 0)._3 shouldBe 0
    WideJoinMatches.binaryMatches(probe, binaryBatch(Seq.empty), 0, 0)._3 shouldBe 0
  }

  it should "distinguish prefixes and lengths" in {
    val build = binaryBatch(Seq(Some(Array[Byte](1, 2)), Some(Array[Byte](1))))
    val probe = binaryBatch(Seq(Some(Array[Byte](1)), Some(Array[Byte](1, 2, 3))))
    val (buildOut, _, count) = WideJoinMatches.binaryMatches(probe, build, 0, 0)
    count shouldBe 1
    buildOut.toSeq shouldBe Seq(1)
  }

  "uuid matches" should "walk duplicate build keys in build order" in {
    val build = uuidBatch(Seq(Some((1L, 2L)), Some((3L, 4L)), Some((1L, 2L))))
    val probe = uuidBatch(Seq(Some((1L, 2L)), Some((3L, 5L))))
    val (buildOut, probeOut, count) = WideJoinMatches.uuidMatches(probe, build, 0, 0)
    count shouldBe 2
    buildOut.toSeq shouldBe Seq(2, 0)
    probeOut.toSeq shouldBe Seq(0, 0)
  }

  it should "never match null keys and refuse wrong kinds" in {
    val build = uuidBatch(Seq(None, Some((1L, 2L))))
    val probe = uuidBatch(Seq(None, Some((1L, 2L))))
    val (buildOut, _, count) = WideJoinMatches.uuidMatches(probe, build, 0, 0)
    count shouldBe 1
    buildOut.toSeq shouldBe Seq(1)
    val wrong = binaryBatch(Seq(Some(Array[Byte](1))))
    val thrown = the[IllegalArgumentException] thrownBy {
      WideJoinMatches.uuidMatches(wrong, build, 0, 0)
    }
    thrown.getMessage should include("expected Uuid")
    val thrownBinary = the[IllegalArgumentException] thrownBy {
      WideJoinMatches.binaryMatches(wrong, uuidBatch(Seq(Some((1L, 2L)))), 0, 0)
    }
    thrownBinary.getMessage should include("expected Binary")
  }
