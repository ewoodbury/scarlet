package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.MemoryLimitExceededException
import com.ewoodbury.scarlet.core.internal.{MemoryScope, Reservation}
import com.ewoodbury.scarlet.execution.MemoryAccount

/**
 * Assignment 1526 (H8): `DirectScatter` reserves the `dest`/`starts`/`rows` arrays and every
 * fill's output arrays against the query's memory account before allocating them, and the recode
 * `Words` table is given the same account. A 1-byte limit refuses a non-empty scatter; a generous
 * limit and with no scope the scatter returns the same rows. An empty batch still reserves its
 * `starts` array, so it needs a real limit.
 */
class TestDirectScatterMemoryLimit1526 extends AnyFlatSpec with Matchers:

  private val pairs = Seq(
    "delta" -> 1,
    "alpha" -> 2,
    "charlie" -> 3,
    "bravo" -> 4,
    "echo" -> 5,
  )

  private def account(limit: Long): MemoryAccount =
    new MemoryAccount(() => 1L << 30, () => false, () => Some(limit))

  private def route(batch: ColumnBatch): (Array[Int], Array[Int]) =
    val keys = ColumnKernel.asUtf8(ColumnKernel.columnAt(batch, 0), 0)
    val dest = new Array[Int](batch.length)
    val counts = new Array[Int](4)
    (0 until batch.length).foreach { row =>
      dest(row) = Math.floorMod(keys.hashes(keys.codes(row)), 4)
      counts(dest(row)) += 1
    }
    (dest, counts)

  private def scatter: Vector[ColumnBatch] =
    DirectScatter.directPublish(Vector(BatchCodec.stringIntPairs(pairs)), 4, 1)(route)

  private def decoded(parts: Vector[ColumnBatch]): Set[(String, Int)] =
    parts.flatMap { batch =>
      batch.columns.toVector match
        case Vector(keys: DictUtf8Column, ints: Int32Column) =>
          (0 until batch.length).map(row => keys.texts(keys.codes(row)) -> ints.values(row))
        case other => fail(s"unexpected columns: $other")
    }.toSet

  "a non-empty scatter" should "return the same rows under a generous limit and with no scope" in {
    decoded(scatter) shouldBe pairs.toSet
    decoded(MemoryScope.using(Some(account(1L << 40)))(scatter)) shouldBe pairs.toSet
  }

  it should "refuse a 1-byte limit" in {
    an[MemoryLimitExceededException] should be thrownBy
      MemoryScope.using(Some(account(1L)))(scatter)
  }

  "a reservation several workers share" should "give back every byte" in {
    (1 to 200).foreach { _ =>
      val held = account(1L << 40)
      val room = new Reservation(Some(held))
      val _ = MorselScheduler.mapSteps(Vector.range(0, 64), 8)((_, _) =>
        (1 to 200).foreach(_ => room.add(8L)),
      )
      room.bytes shouldBe 64L * 200L * 8L
      room.close()
      held.usedBytes shouldBe 0L
    }
  }

  "an empty scatter" should "succeed under a 1-byte limit, estimating zero" in {
    val empty =
      DirectScatter.directPublish(Vector(BatchCodec.stringIntPairs(Seq.empty)), 4, 1)(route)
    MemoryScope.using(Some(account(1L)))(empty).map(_.length).sum shouldBe 0
  }
