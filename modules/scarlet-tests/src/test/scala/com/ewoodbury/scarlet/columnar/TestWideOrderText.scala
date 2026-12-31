package com.ewoodbury.scarlet.columnar.internal

import java.nio.charset.StandardCharsets.UTF_8

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.{DictHashes, SortKey, TextRule, Texts}

/** Text that is held as bytes sorts like strings, and no string is made for it. */
class TestWideOrderText extends AnyFlatSpec with Matchers:

  private val random = new Random(31)

  private def bytes(texts: Vector[String]): Texts =
    val each = texts.map(_.getBytes(UTF_8))
    Texts.checked(each.toArray.flatten, each.scanLeft(0)(_ + _.length).toArray, 0, texts.size)

  /** The same entries as a pick out of two others. */
  private def picked(texts: Vector[String]): Texts =
    val leaves = Array(bytes(texts), bytes(texts.reverse))
    val refs = Array.tabulate(texts.size)(at =>
      if at % 2 == 0 then at.toLong else (1L << 32) | (texts.size - 1 - at),
    )
    Texts.pick(leaves, refs, texts.size, ascii = false)

  private def batch(texts: Texts, rows: Vector[Option[Int]], first: Int): ColumnBatch =
    val validity = Validity.packed(rows.map(_.isDefined).toArray)
    val codes = rows.map(_.getOrElse(0)).toArray
    val columns = Vector(
      Int32Column.of(Array.tabulate(rows.size)(_ % 3), Validity.allValid(rows.size), rows.size),
      DictUtf8Column.hashed(texts, new DictHashes(texts), codes, validity, rows.size),
      Int32Column.of(
        Array.tabulate(rows.size)(_ + first),
        Validity.allValid(rows.size),
        rows.size,
      ),
    )
    new ColumnBatch(columns.map(_.logicalType), columns, rows.size)

  private def numbers(batch: ColumnBatch): Vector[Int] =
    batch.columns.lift(2) match
      case Some(found: Int32Column) => found.values.take(batch.length).toVector
      case other => fail(s"no row numbers: $other")

  "a sort by text" should "give the order of the strings, whatever holds them" in {
    (0 until 40).foreach { round =>
      val forms = Array[Vector[String] => Texts](bytes, picked, words => Texts.of(words.toArray))
      val parts = Vector.tabulate(1 + round % 3) { part =>
        val words = Vector.fill(1 + random.nextInt(30))(
          Vector
            .fill(random.nextInt(4))(Array("a", "b", "é", "😀", "￿")(random.nextInt(5)))
            .mkString,
        )
        // Strings in one batch of some rounds, and bytes in all of the others.
        val form = forms(if round % 4 == 0 then random.nextInt(3) else (round + part) % 2)
        val rows = Vector.fill(50)(
          Option.when(random.nextInt(8) > 0)(random.nextInt(words.size)),
        )
        (words, form(words), rows)
      }
      val batches = parts.zipWithIndex.map { case ((_, texts, rows), part) =>
        batch(texts, rows, part * 50)
      }
      val cells = parts.flatMap((words, _, rows) => rows.map(_.map(words))).toArray
      val unmade = parts.map((_, texts, _) => texts.unmade(texts.length))
      Vector(false, true).foreach { descending =>
        def by(left: Int, right: Int): Int =
          (cells(left), cells(right)) match
            case (Some(a), Some(b)) =>
              if descending then TextRule.compare(b, a) else TextRule.compare(a, b)
            case (a, b) => java.lang.Boolean.compare(a.isEmpty, b.isEmpty)
        val rows = cells.indices.toVector
        val one = rows.sortWith((a, b) => by(a, b) < 0)
        val two = rows.sortWith { (a, b) =>
          val lead = Integer.compare(a % 50 % 3, b % 50 % 3)
          if lead != 0 then lead < 0 else by(a, b) < 0
        }
        val text = SortKey(1, descending)
        numbers(WideOrder.sort(batches, Vector(text))) shouldBe one
        numbers(WideOrder.sort(batches, Vector(SortKey(0, false), text))) shouldBe two
        numbers(WideOrder.top(batches, Vector(SortKey(0, false), text), 20, 1)) shouldBe two.take(
          20,
        )
        numbers(WideOrder.top(batches, Vector(text, SortKey(2, false)), 20, 1)) shouldBe one.take(
          20,
        )
      }
      if round % 4 != 0 then parts.map((_, texts, _) => texts.unmade(texts.length)) shouldBe unmade
    }
  }
