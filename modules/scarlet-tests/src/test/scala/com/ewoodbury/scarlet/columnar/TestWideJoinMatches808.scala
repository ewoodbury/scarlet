package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

class TestWideJoinMatches808 extends AnyFlatSpec with Matchers:

  private def binaryBatch(values: Vector[Option[Array[Byte]]]): ColumnBatch =
    val offsets = new Array[Int](values.length + 1)
    values.zipWithIndex.foreach { (value, index) =>
      offsets(index + 1) = offsets(index) + value.map(_.length).getOrElse(0)
    }
    val bytes = new Array[Byte](offsets(values.length))
    values.zipWithIndex.foreach { (value, index) =>
      value.foreach(chunk => System.arraycopy(chunk, 0, bytes, offsets(index), chunk.length))
    }
    val present = values.map(_.isDefined).toArray
    val column = BinaryColumn.of(
      offsets,
      bytes,
      Validity.pack(values.length, row => present(row)),
      values.length,
    )
    new ColumnBatch(Vector(LogicalType.Binary), Vector(column), column.length)

  private def uuidBatch(values: Vector[Option[(Long, Long)]]): ColumnBatch =
    val msbs = new Array[Long](values.length)
    val lssbs = new Array[Long](values.length)
    val present = values.map(_.isDefined).toArray
    values.zipWithIndex.foreach {
      case (Some((msb, lsb)), index) =>
        msbs(index) = msb
        lssbs(index) = lsb
      case (None, _) => ()
    }
    val column =
      UuidColumn.of(msbs, lssbs, Validity.pack(values.length, row => present(row)), values.length)
    new ColumnBatch(Vector(LogicalType.Uuid), Vector(column), column.length)

  private def expect(
      result: (Array[Int], Array[Int], Int),
      expectedBuild: Vector[Int],
      expectedProbe: Vector[Int],
  ): Unit =
    val (buildOut, probeOut, count) = result
    count shouldBe expectedBuild.length
    buildOut.toVector shouldBe expectedBuild
    probeOut.toVector shouldBe expectedProbe

  "binaryMatches" should "match duplicates in probe order, newest build first, skipping nulls" in {
    val build = binaryBatch(
      Vector(Some(Array[Byte](1)), Some(Array[Byte](2)), Some(Array[Byte](1)), None),
    )
    val probe = binaryBatch(
      Vector(Some(Array[Byte](1)), None, Some(Array[Byte](2)), Some(Array[Byte](3))),
    )
    expect(
      WideJoinMatches.binaryMatches(probe, build, 0, 0),
      Vector(2, 0, 1),
      Vector(0, 0, 2),
    )
  }

  it should "return no matches for an empty build, an empty probe, or disjoint keys" in {
    val build = binaryBatch(Vector(Some(Array[Byte](1)), Some(Array[Byte](2))))
    val probe = binaryBatch(Vector(Some(Array[Byte](1)), Some(Array[Byte](2))))
    val empty = binaryBatch(Vector.empty)
    expect(WideJoinMatches.binaryMatches(probe, empty, 0, 0), Vector.empty, Vector.empty)
    expect(WideJoinMatches.binaryMatches(empty, build, 0, 0), Vector.empty, Vector.empty)
    expect(
      WideJoinMatches.binaryMatches(
        binaryBatch(Vector(Some(Array[Byte](9)))),
        build,
        0,
        0,
      ),
      Vector.empty,
      Vector.empty,
    )
  }

  it should "grow the output past its initial capacity on many duplicate matches" in {
    val build = binaryBatch(Vector.fill(20)(Some(Array[Byte](7))))
    val probe = binaryBatch(Vector(Some(Array[Byte](7))))
    expect(
      WideJoinMatches.binaryMatches(probe, build, 0, 0),
      (19 to 0 by -1).toVector,
      Vector.fill(20)(0),
    )
  }

  "uuidMatches" should "match duplicates in probe order, newest build first, skipping nulls" in {
    val build = uuidBatch(
      Vector(Some((1L, 2L)), Some((3L, 4L)), Some((1L, 2L)), None),
    )
    val probe = uuidBatch(
      Vector(Some((1L, 2L)), None, Some((9L, 9L)), Some((3L, 4L))),
    )
    expect(
      WideJoinMatches.uuidMatches(probe, build, 0, 0),
      Vector(2, 0, 1),
      Vector(0, 0, 3),
    )
  }

  it should "return no matches for an empty build, an empty probe, or disjoint keys" in {
    val build = uuidBatch(Vector(Some((1L, 2L)), Some((3L, 4L))))
    val probe = uuidBatch(Vector(Some((1L, 2L)), Some((3L, 4L))))
    val empty = uuidBatch(Vector.empty)
    expect(WideJoinMatches.uuidMatches(probe, empty, 0, 0), Vector.empty, Vector.empty)
    expect(WideJoinMatches.uuidMatches(empty, build, 0, 0), Vector.empty, Vector.empty)
    expect(
      WideJoinMatches.uuidMatches(
        uuidBatch(Vector(Some((9L, 9L)))),
        build,
        0,
        0,
      ),
      Vector.empty,
      Vector.empty,
    )
  }

  it should "grow the output past its initial capacity on many duplicate matches" in {
    val build = uuidBatch(Vector.fill(20)(Some((5L, 6L))))
    val probe = uuidBatch(Vector(Some((5L, 6L))))
    expect(
      WideJoinMatches.uuidMatches(probe, build, 0, 0),
      (19 to 0 by -1).toVector,
      Vector.fill(20)(0),
    )
  }

end TestWideJoinMatches808
