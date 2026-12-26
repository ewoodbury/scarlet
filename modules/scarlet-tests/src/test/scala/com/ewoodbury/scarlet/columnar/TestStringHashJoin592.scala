package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/** String hash join after the build/probe consolidation (592). */
final class TestStringHashJoin592 extends AnyFlatSpec with Matchers:

  private def utf8(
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

  private def ints(values: Array[Int], present: Array[Boolean]): Int32Column =
    Int32Column.of(values, Validity.pack(values.length, row => present(row)), values.length)

  private def batch(key: DictUtf8Column, value: Int32Column): ColumnBatch =
    new ColumnBatch(Vector(LogicalType.Utf8Dict, LogicalType.Int32), Vector(key, value), key.length)

  private def triples(out: ColumnBatch): Vector[(String, Option[Int], Option[Int])] =
    val keys = out.columns.lift(0) match
      case Some(column: DictUtf8Column) => column
      case _ => fail(s"unexpected join key: ${out.columns}")
    val left = out.columns.lift(1) match
      case Some(column: Int32Column) => column
      case _ => fail(s"unexpected join left: ${out.columns}")
    val right = out.columns.lift(2) match
      case Some(column: Int32Column) => column
      case _ => fail(s"unexpected join right: ${out.columns}")
    (0 until out.length).map { row =>
      (
        keys.dictionary(keys.codes(row)),
        if (left.isValid(row)) then Some(left.values(row)) else None,
        if (right.isValid(row)) then Some(right.values(row)) else None,
      )
    }.toVector

  "a bucket join" should "keep rows with clear value bits and drop clear key bits" in {
    val build = batch(
      utf8(Array("a", "b"), Array(0, 1), Array(true, true)),
      ints(Array(1, 2), Array(false, true)),
    )
    val probe = batch(
      utf8(Array("a", "b"), Array(0, 1, 0), Array(true, false, true)),
      ints(Array(5, 6, 7), Array(true, true, false)),
    )
    triples(StringHashJoin.joinBucket(build, probe)) shouldBe Vector(
      ("a", None, Some(5)),
      ("a", None, None),
    )
  }

  it should "publish nothing when either side is empty" in {
    val build = batch(utf8(Array("a"), Array(0), Array(true)), ints(Array(1), Array(true)))
    val empty = batch(
      utf8(Array("a"), Array.empty[Int], Array.empty[Boolean]),
      ints(Array.empty[Int], Array.empty[Boolean]),
    )
    StringHashJoin.joinBucket(build, empty).length shouldBe 0
    StringHashJoin.joinBucket(empty, build).length shouldBe 0
    StringHashJoin.inner(Vector.empty, Vector(build), 2, 1).foreach(_.length shouldBe 0)
  }
