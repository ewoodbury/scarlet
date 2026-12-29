package com.ewoodbury.scarlet.columnar

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.{Int64Column, KeyRanks, LongHashJoin, Validity}

/** Ranks of sparse keys, and the joins that place their build rows by them. */
final class TestKeyRanks extends AnyFlatSpec with Matchers:

  private type Keys = Vector[Option[Long]]

  private def column(keys: Keys): Int64Column =
    Int64Column.of(
      keys.map(_.getOrElse(0L)).toArray,
      Validity.packed(keys.map(_.isDefined).toArray),
      keys.length,
    )

  private def pairs(build: Keys, probe: Keys): Vector[(Int, Int)] =
    val (left, right, count) = LongHashJoin.innerIndices(column(build), column(probe))
    left.take(count).zip(right.take(count)).toVector

  private def wanted(build: Keys, probe: Keys): Vector[(Int, Int)] =
    val rowsOf =
      build.zipWithIndex.collect { case (Some(key), row) => (key, row) }.groupMap(_._1)(_._2)
    probe.zipWithIndex.flatMap {
      case (Some(key), row) => rowsOf.getOrElse(key, Vector.empty[Int]).reverse.map((_, row))
      case _ => Vector.empty[(Int, Int)]
    }

  "key ranks" should "number the keys in order and know which are missing" in {
    val keys = Vector(-130L, -64L, -1L, 0L, 63L, 64L, 5000L)
    val ranks =
      KeyRanks(column(keys.reverse.map(Option(_)) :+ None), allPresent = false, -130L, 5131L)
    ranks.size shouldBe keys.length
    keys.map(ranks.of) shouldBe keys.indices.toVector
    Vector(-131L, -129L, 1L, 62L, 65L, 4999L, 5001L, 9000L, Long.MinValue, Long.MaxValue)
      .map(ranks.of)
      .distinct shouldBe Vector(-1)
  }

  "a join of integer keys" should "match in a dense, a sparse, and a very wide range" in {
    val random = new Random(7)
    val ranges = Vector(
      (-1000L, 3000L),
      (-3000L, 9000L),
      (5L, 100000L),
      (-60000L, 190000L),
      (0L, 40000000L),
      (Int.MinValue.toLong, 1L << 32),
      (Int.MaxValue.toLong - 90000L, 90001L),
    )
    for
      (low, span) <- ranges
      repeats <- Vector(false, true)
      nulls <- Vector(false, true)
    do
      def key(): Long = low + (random.nextDouble() * span.toDouble).toLong
      val distinct = Array.fill(if repeats then 900 else 2700)(key()).distinct
      def chosen(): Long = distinct(random.nextInt(distinct.length))
      val build = (if repeats then Vector.fill(2700)(chosen()) else distinct.toVector)
        .map(found => Option.unless(nulls && random.nextInt(9) == 0)(found))
      val probe = Vector.fill(4000) {
        random.nextInt(10) match
          case 0 if nulls => None
          case 1 => Some(low - 1L - random.nextInt(1000))
          case 2 => Some(random.nextLong())
          case near if near < 6 => Some(key())
          case _ => Some(chosen())
      }
      withClue(s"from $low over $span, repeats $repeats, nulls $nulls: ") {
        pairs(build, probe) shouldBe wanted(build, probe)
      }
  }
