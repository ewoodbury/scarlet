package com.ewoodbury.scarlet.parquet

import java.io.ByteArrayOutputStream

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.ScanBloom
import com.ewoodbury.scarlet.parquet.internal.RleCursor

/** The group unpacker, the selected-row decoder and the bloom selection loops, at every width. */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
class TestRleCursorLead extends AnyFlatSpec with Matchers:

  private def varint(out: ByteArrayOutputStream, value: Int): Unit =
    var left = value
    while left >= 0x80 do
      out.write((left & 0x7f) | 0x80)
      left >>>= 7
    out.write(left)

  /** Mixed repeated and bit-packed runs, written bit by bit, with the values they hold. */
  private def encoded(random: Random, width: Int, runs: Int): (Array[Byte], Array[Int]) =
    val out = new ByteArrayOutputStream()
    val mask = (1L << width) - 1L
    val values = Array.newBuilder[Int]
    (0 until runs).foreach { _ =>
      if random.nextInt(3) == 0 then
        val length = 1 + random.nextInt(40)
        val value = (random.nextLong() & mask).toInt
        varint(out, length << 1)
        (0 until (width + 7) / 8).foreach(b => out.write((value >>> (8 * b)) & 0xff))
        values ++= Array.fill(length)(value)
      else
        val groups = 1 + random.nextInt(12)
        val packed = Array.fill(groups * 8)((random.nextLong() & mask).toInt)
        val section = new Array[Byte](groups * width)
        packed.zipWithIndex.foreach { (value, index) =>
          (0 until width).foreach { b =>
            if ((value >>> b) & 1) == 1 then
              val bit = index * width + b
              section(bit / 8) = (section(bit / 8) | (1 << (bit % 8))).toByte
          }
        }
        varint(out, (groups << 1) | 1)
        out.write(section, 0, section.length)
        values ++= packed
    }
    (out.toByteArray, values.result())

  "RleCursor" should "decode, skip and select rows alike at every width" in {
    val random = new Random(20261228L)
    (0 to 32).foreach { width =>
      (0 until 30).foreach { _ =>
        val lead = random.nextInt(5)
        val (body, expected) = encoded(random, width, 1 + random.nextInt(8))
        val cursor = new RleCursor
        // The page ends with the last run, so the tail never has eight spare bytes.
        cursor.reset(new Array[Byte](lead) ++ body, lead, width)
        var at = 0
        while at < expected.length do
          val take = math.min(expected.length - at, 1 + random.nextInt(90))
          random.nextInt(4) match
            case 0 => cursor.skip(take)
            case 1 =>
              val sel = (0 until take).filter(_ => random.nextInt(4) == 0).toArray
              val got = Array.fill(take)(-7)
              cursor.decodeAt(got, sel, sel.length, take)
              val rows = sel.toSet
              withClue(s"width $width at $at: ") {
                got.toVector shouldBe Vector.tabulate(take)(i =>
                  if rows(i) then expected(at + i) else -7,
                )
              }
            case _ =>
              val offset = random.nextInt(3)
              val got = Array.fill(offset + take)(-7)
              cursor.decode(got, offset, take)
              withClue(s"width $width at $at: ") {
                got.toVector shouldBe Vector.fill(offset)(-7) ++ expected.slice(at, at + take)
              }
          at += take
      }
    }
  }

  "ScanBloom selection" should "keep the same rows as the single-key test" in {
    val random = new Random(7L)
    val blocks = new Array[Long](64)
    val keys = Vector.fill(40)(random.nextInt(640).toLong - 100L)
    keys.foreach { key =>
      val hash = ScanBloom.mix64(key)
      val block = ScanBloom.blockIndex(hash, 63)
      blocks(block) = blocks(block) | ScanBloom.bitMask(hash)
    }
    val bits = new Array[Long](10)
    keys.foreach { key =>
      val at = key + 100L
      bits((at >>> 6).toInt) = bits((at >>> 6).toInt) | (1L << (at & 63L))
    }
    val edges = Vector(Int.MinValue, Int.MaxValue, -101, -100, 539, 540)
    val ints = (Vector.fill(2000)(random.nextInt(1000) - 300) ++ edges).toArray
    val longs = ints.map(_.toLong) ++ Array(Long.MinValue, Long.MaxValue)
    Vector(
      new ScanBloom(ColumnKind.Int64, blocks),
      new ScanBloom(ColumnKind.Int64, blocks, bits, -100L),
    ).foreach { bloom =>
      val sel = longs.indices.filter(_ => random.nextInt(3) > 0).toArray
      val out = new Array[Int](longs.length)
      val kept = bloom.selectLongs(longs, sel, sel.length, out)
      out.take(kept).toVector shouldBe sel.filter(row => bloom.has(longs(row))).toVector
      val narrow = sel.filter(_ < ints.length)
      val keptInts = bloom.selectInts(ints, narrow, narrow.length, out)
      out.take(keptInts).toVector shouldBe
        narrow.filter(row => bloom.has(ints(row).toLong)).toVector
    }
  }
