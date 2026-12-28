package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/**
 * `BinaryIntern` and `UuidIntern` share the slot table in `DistinctKernel.InternTable`. These
 * tests pin the shared behavior: first-seen ids from 1, duplicates returning the same id, `find`
 * returning 0 for an unseen value, and every id surviving the rehashes past the initial 16-slot
 * capacity.
 */
final class TestDistinctKernelInternTwins818 extends AnyFlatSpec with Matchers:

  "BinaryIntern" should "give first-seen ids and return duplicates to the same id" in {
    val intern = new DistinctKernel.BinaryIntern
    val a = Array[Byte](97)
    val ab = Array[Byte](97, 98)
    val abc = Array[Byte](97, 98, 99)
    intern.idOf(a, 0, a.length) shouldBe 1
    intern.idOf(ab, 0, ab.length) shouldBe 2
    intern.idOf(a, 0, a.length) shouldBe 1
    intern.idOf(abc, 0, abc.length) shouldBe 3
    intern.idOf(ab, 0, ab.length) shouldBe 2
    intern.count shouldBe 3L
  }

  "BinaryIntern" should "distinguish a prefix from its extension and the empty value" in {
    val intern = new DistinctKernel.BinaryIntern
    val empty = Array.empty[Byte]
    intern.idOf(empty, 0, 0) shouldBe 1
    intern.idOf(Array[Byte](97), 0, 1) shouldBe 2
    intern.idOf(Array[Byte](97, 98), 0, 2) shouldBe 3
    intern.find(Array[Byte](97, 98), 0, 2) shouldBe 3
    intern.find(Array[Byte](97, 99), 0, 2) shouldBe 0
    intern.find(empty, 0, 0) shouldBe 1
    intern.count shouldBe 3L
  }

  "BinaryIntern" should "keep every id across grows past the initial capacity" in {
    val intern = new DistinctKernel.BinaryIntern
    val ids = Array.tabulate(40)(i => intern.idOf(Array[Byte](i.toByte), 0, 1))
    ids shouldBe (1 to 40).toArray
    ids.zipWithIndex.foreach { case (id, i) =>
      intern.find(Array[Byte](i.toByte), 0, 1) shouldBe id
      intern.idOf(Array[Byte](i.toByte), 0, 1) shouldBe id
    }
    intern.count shouldBe 40L
  }

  "BinaryIntern" should "intern a column row by row" in {
    val column = BinaryColumn.of(
      Array(0, 2, 4, 6),
      Array[Byte](97, 98, 99, 100, 101, 102),
      Validity.allValid(3),
      3,
    )
    val intern = new DistinctKernel.BinaryIntern
    val seen = Array.tabulate(3)(row => intern.idOf(column, row))
    seen shouldBe Array(1, 2, 3)
    intern.find(column, 0) shouldBe 1
    intern.find(column, 1) shouldBe 2
    intern.count shouldBe 3L
  }

  "UuidIntern" should "give first-seen ids and return duplicates to the same id" in {
    val intern = new DistinctKernel.UuidIntern
    intern.idOf(1L, 2L) shouldBe 1
    intern.idOf(1L, 3L) shouldBe 2
    intern.idOf(1L, 2L) shouldBe 1
    intern.idOf(2L, 2L) shouldBe 3
    intern.idOf(0L, 0L) shouldBe 4
    intern.count shouldBe 4L
  }

  "UuidIntern" should "find a stored pair and return 0 for an unseen one" in {
    val intern = new DistinctKernel.UuidIntern
    intern.idOf(9L, 8L) shouldBe 1
    intern.find(9L, 8L) shouldBe 1
    intern.find(9L, 9L) shouldBe 0
    intern.find(Long.MinValue, Long.MaxValue) shouldBe 0
    intern.count shouldBe 1L
  }

  "UuidIntern" should "keep every id across grows past the initial capacity" in {
    val intern = new DistinctKernel.UuidIntern
    val ids = Array.tabulate(40)(i => intern.idOf(i.toLong, -i.toLong))
    ids shouldBe (1 to 40).toArray
    ids.zipWithIndex.foreach { case (id, i) =>
      intern.find(i.toLong, -i.toLong) shouldBe id
      intern.idOf(i.toLong, -i.toLong) shouldBe id
    }
    intern.count shouldBe 40L
  }

  "UuidIntern" should "intern a column row by row" in {
    val column = UuidColumn.of(
      Array(1L, 1L, 2L),
      Array(2L, 3L, 2L),
      Validity.allValid(3),
      3,
    )
    val intern = new DistinctKernel.UuidIntern
    val seen = Array.tabulate(3)(row => intern.idOf(column, row))
    seen shouldBe Array(1, 2, 3)
    intern.find(column, 0) shouldBe 1
    intern.find(column, 2) shouldBe 3
    intern.count shouldBe 3L
  }

  "both intern tables" should "start empty with no ids" in {
    val binary = new DistinctKernel.BinaryIntern
    val uuid = new DistinctKernel.UuidIntern
    binary.count shouldBe 0L
    uuid.count shouldBe 0L
    binary.find(Array[Byte](1), 0, 1) shouldBe 0
    uuid.find(1L, 1L) shouldBe 0
  }
