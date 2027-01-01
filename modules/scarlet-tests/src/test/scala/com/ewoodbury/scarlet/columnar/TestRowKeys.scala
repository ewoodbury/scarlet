package com.ewoodbury.scarlet.columnar

import java.nio.charset.StandardCharsets

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{FloatOrder, SortKey, TextBytes, TextRule, Texts}

/**
 * `WideOrder` against a plain stable sort that compares the values themselves: every kind of key,
 * both directions, nulls on both sides, one to four keys, and several batches.
 */
final class TestRowKeys extends AnyFlatSpec with Matchers:

  /** A column in pieces, and how two of its rows compare when both have a value. */
  private final class Key(
      val parts: Array[Column],
      val valid: Int => Boolean,
      val compare: (Int, Int) => Int,
  )

  private val sizes = Array(700, 1, 0, 1299)
  private val rows = sizes.sum
  private val starts = sizes.scanLeft(0)(_ + _)

  private def cut(make: (Int, Int, Validity) => Column, valid: Array[Boolean]): Array[Column] =
    sizes.zip(starts).map { (size, from) =>
      make(from, size, Validity.pack(size, at => valid(from + at)))
    }

  private def longs(values: Array[Long], valid: Array[Boolean], kind: Int): Key =
    val parts = cut(
      (from, size, present) =>
        val some = values.slice(from, from + size)
        kind match
          case 0 => Int64Column.of(some, present, size)
          case 1 => TimestampColumn.of(some, present, size)
          case 2 => Int32Column.of(some.map(_.toInt), present, size)
          case 3 => DateColumn.of(some.map(_.toInt), present, size)
          case _ => DecimalColumn.trusted(18, 2, some, present, size)
      ,
      valid,
    )
    def at(row: Int) = if kind == 2 || kind == 3 then values(row).toInt.toLong else values(row)
    new Key(parts, valid(_), (left, right) => java.lang.Long.compare(at(left), at(right)))

  private def doubles(values: Array[Double], valid: Array[Boolean]): Key =
    new Key(
      cut((from, size, ok) => Float64Column.of(values.slice(from, from + size), ok, size), valid),
      valid(_),
      (left, right) => FloatOrder.compare(values(left), values(right)),
    )

  private def texts(values: Array[String], valid: Array[Boolean], bytes: Boolean): Key =
    val parts = cut(
      (from, size, present) =>
        val own = values.slice(from, from + size)
        val entries = own.distinct
        val codes = own.map(entries.indexOf(_))
        val held =
          if !bytes then Texts.of(entries)
          else
            val all = entries.map(_.getBytes(StandardCharsets.UTF_8))
            Texts.trusted(all.flatten, all.scanLeft(0)(_ + _.length), all.length, false)
        DictUtf8Column.of(held, codes, present, size)
      ,
      valid,
    )
    new Key(parts, valid(_), (left, right) => TextRule.compare(values(left), values(right)))

  private def binaries(values: Array[Array[Byte]], valid: Array[Boolean]): Key =
    new Key(
      cut(
        (from, size, present) =>
          val own = values.slice(from, from + size)
          BinaryColumn.of(own.scanLeft(0)(_ + _.length), own.flatten, present, size)
        ,
        valid,
      ),
      valid(_),
      (left, right) => java.util.Arrays.compareUnsigned(values(left), values(right)),
    )

  private def uuids(high: Array[Long], low: Array[Long], valid: Array[Boolean]): Key =
    new Key(
      cut(
        (from, size, ok) =>
          UuidColumn.of(high.slice(from, from + size), low.slice(from, from + size), ok, size),
        valid,
      ),
      valid(_),
      (left, right) =>
        val first = java.lang.Long.compareUnsigned(high(left), high(right))
        if first != 0 then first else java.lang.Long.compareUnsigned(low(left), low(right)),
    )

  private val edges = Array(0L, 1L, -1L, Long.MaxValue, Long.MinValue, Long.MaxValue - 1L)
  private val reals = Array(
    0.0,
    -0.0,
    Double.NaN,
    Double.PositiveInfinity,
    -1.5,
    1e-300,
    Double.NegativeInfinity,
    Double.MaxValue,
    Double.MinPositiveValue,
  )
  private val words = Array(
    "",
    "a",
    "a\u0000",
    "ab",
    "abcdefg",
    "abcdefgh",
    "abcdefghi",
    "abcdefg\u0000",
    "abcdefghijklmnop1",
    "abcdefghijklmnop2",
    "zeta",
    "\u00e9t\u00e9",
    "\uffee",
    "\ud83d\ude00",
    "\ud83d\ude00\ud83d\ude01x",
    "abcdef\u00e9",
    "\u0000",
  )

  private def pick[A](from: Array[A], random: Random): A = from(random.nextInt(from.length))

  private def key(random: Random): Key =
    val nulls = pick(Array(0.0, 0.0, 0.3, 1.0), random)
    val valid = Array.fill(rows)(random.nextDouble() >= nulls)
    val spread = pick(Array(1, 3, 50, 100000), random)
    random.nextInt(8) match
      case 0 =>
        longs(Array.fill(rows)(random.nextInt(spread).toLong - 1L), valid, random.nextInt(5))
      case 1 => longs(Array.fill(rows)(pick(edges, random)), valid, random.nextInt(5))
      case 2 => longs(Array.fill(rows)(random.nextLong()), valid, random.nextInt(2))
      case 3 => doubles(Array.fill(rows)(pick(reals, random)), valid)
      case 4 => doubles(Array.fill(rows)(random.nextGaussian()), valid)
      case 5 => texts(Array.fill(rows)(pick(words, random)), valid, random.nextBoolean())
      case 6 =>
        val long = "http://example.org/a/long/path/"
        texts(Array.fill(rows)(long + random.nextInt(spread)), valid, random.nextBoolean())
      case _ =>
        if random.nextBoolean() then
          binaries(
            Array.fill(rows)(Array.fill(random.nextInt(12))(random.nextInt(3).toByte)),
            valid,
          )
        else
          val high = Array.fill(rows)(pick(edges, random))
          uuids(high, Array.fill(rows)(pick(edges, random)), valid)

  private def expected(keys: Vector[Key], orders: Vector[SortKey]): Vector[Long] =
    val order: Ordering[Int] = (left, right) =>
      keys.iterator
        .zip(orders)
        .map { (key, by) =>
          (key.valid(left), key.valid(right)) match
            case (true, true) =>
              val found = key.compare(left, right)
              if by.descending then -Integer.signum(found) else found
            case (false, false) => 0
            case (present, _) => if present == by.nullsFirst then 1 else -1
        }
        .find(_ != 0)
        .getOrElse(0)
    Vector.range(0, rows).sorted(using order).map(_.toLong)

  private def numbers(batch: ColumnBatch): Vector[Long] =
    batch.columns.lastOption
      .collect { case ids: Int64Column =>
        ids.values.take(batch.length).toVector
      }
      .getOrElse(Vector.empty[Long])

  "WideOrder" should "sort as a plain sort does, for every kind of key" in {
    Vector.range(0, 150).foreach { seed =>
      val random = new Random(seed.toLong)
      val keys = Vector.fill(1 + random.nextInt(4))(key(random))
      val orders =
        keys.indices.toVector.map(SortKey(_, random.nextBoolean(), random.nextBoolean()))
      val batches = sizes.indices.toVector.map { at =>
        val ids = Array.range(starts(at), starts(at + 1)).map(_.toLong)
        val columns = keys.map(_.parts(at)) :+
          Int64Column.of(ids, Validity.allValid(sizes(at)), sizes(at))
        new ColumnBatch(columns.map(_.logicalType), columns, sizes(at))
      }
      val right = expected(keys, orders)
      withClue(s"seed $seed $orders: ") {
        numbers(WideOrder.sort(batches, orders, 4)) shouldBe right
        Vector(0, 1, 40, 1999).foreach { count =>
          numbers(WideOrder.top(batches, orders, count, 4)) shouldBe right.take(count)
        }
      }
    }
  }

  it should "sort many rows with several threads, and cut a large limit" in {
    val many = 300000
    val random = new Random(7L)
    val ids = Array.range(0, many).map(_.toLong)
    Vector(5, 40000, Int.MaxValue).foreach { spread =>
      val first = Array.fill(many)(random.nextInt(spread).toLong * 1000003L)
      val second = Array.fill(many)(random.nextLong())
      val all = Validity.allValid(many)
      val columns = Vector(first, second, ids).map(Int64Column.of(_, all, many))
      val batch = new ColumnBatch(columns.map(_.logicalType), columns, many)
      val batches = Vector(
        ColumnBatches.copyRange(batch, 0, 131072),
        ColumnBatches.copyRange(batch, 131072, many - 131072),
      )
      val orders = Vector(SortKey(0, true), SortKey(1, false))
      val right =
        Vector.range(0, many).sortBy(row => (-first(row), second(row), row)).map(_.toLong)
      numbers(WideOrder.sort(batches, orders, 4)) shouldBe right
      numbers(WideOrder.sort(batches, orders, 1)) shouldBe right
      Vector(4097, 100000, many - 1).foreach { count =>
        numbers(WideOrder.top(batches, orders, count, 4)) shouldBe right.take(count)
      }
    }
  }

  "TextBytes.lead" should "be the same for a text and its bytes, and compare as the texts do" in {
    words.foreach { text =>
      val bytes = text.getBytes(StandardCharsets.UTF_8)
      TextBytes.lead(text) shouldBe TextBytes.lead(bytes, 0, bytes.length)
      words.foreach { other =>
        val found =
          java.lang.Long.compareUnsigned(TextBytes.lead(text), TextBytes.lead(other))
        if found != 0 then
          Integer.signum(found) shouldBe Integer.signum(TextRule.compare(text, other))
      }
    }
  }
