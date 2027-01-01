package com.ewoodbury.scarlet.columnar

import java.nio.charset.StandardCharsets

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.MemoryLimitExceededException
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.support.CountingMemory

/**
 * Work on a large dictionary of bytes leaves no strings behind in it, because a scan holds the
 * dictionary for as long as its rows, and nothing counts the strings.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
final class TestTextRows extends AnyFlatSpec with Matchers:

  private val count = 30000

  // Each text on two rows, some of them not ASCII, and a null now and then.
  private val words =
    Vector.tabulate(count / 2)(i => if i % 7 == 0 then s"Élan \ud83d\ude00 $i" else s" Word $i")
  private val cells: Vector[Option[String]] =
    Vector.tabulate(count)(row => Option.when(row % 9 != 4)(row * 7 % words.size).map(words))
  private val present = cells.map(_.isDefined).toArray
  private val codes =
    Array.tabulate(count)(row => if present(row) then row * 7 % words.size else 0)

  private def column(texts: Texts): DictUtf8Column =
    DictUtf8Column.of(texts, codes, Validity.packed(present), count)

  private def encoded: DictUtf8Column =
    val parts = words.map(_.getBytes(StandardCharsets.UTF_8))
    column(
      Texts.trusted(
        parts.flatten.toArray,
        parts.scanLeft(0)(_ + _.length).toArray,
        words.size,
        false,
      ),
    )

  private def constant(text: String): DictUtf8Column =
    DictUtf8Column.of(Array(text), new Array[Int](count), Validity.allValid(count), count)

  private def heap(column: Column): Long =
    var sum = 0L
    HeldBytes.visit(column, (_, bytes) => sum += bytes)
    sum

  /** Each row as text, so one list holds functions of every kind. */
  private def read(column: Column): Vector[Option[String]] =
    Vector.tabulate(count) { row =>
      Option.when(column.isValid(row))(column match
        case text: DictUtf8Column => text.texts(text.codes(row))
        case ints: Int32Column => ints.values(row).toString
        case bools: BoolColumn => (bools.values(row) != 0).toString
        case other => fail(s"unexpected ${other.logicalType}"))
    }

  private val works: Vector[(String, Column => Column, String => String)] = Vector(
    ("upper", WideText.upper(_, count), TextRule.upper),
    ("lower", WideText.lower(_, count), TextRule.lower),
    ("reverse", WideText.reverse(_, count), TextRule.reverse),
    ("trim", WideText.trim(_, TextTrim.Both, count), TextRule.trim(_, TextTrim.Both)),
    ("slice", WideText.slice(_, 2, 5, count), TextRule.slice(_, 2, 5)),
    ("host", WideText.host(_, count), HostText.extract),
    ("concat", c => WideText.concat(c, constant("x"), false, count), _ + "x"),
    (
      "concat_ws",
      c => WideText.concatWs(constant("-"), Vector(c, constant("x")), count),
      _ + "-x",
    ),
    (
      "replace",
      c => WideText.replace(c, constant("o"), constant("00"), count),
      _.replace("o", "00"),
    ),
    (
      "translate",
      c => WideText.translate(c, constant("o"), constant("0"), count),
      _.replace("o", "0"),
    ),
    ("ascii", WideText.ascii(_, count), TextRule.ascii(_).toString),
    (
      "position",
      c => WideText.position(c, constant("rd"), count),
      TextRule.position(_, "rd").toString,
    ),
    (
      "starts_with",
      c => WideText.startsWith(c, constant(" W"), count),
      _.startsWith(" W").toString,
    ),
    (
      "regexp_matches",
      c => WideText.regexpMatches(c, "1[0-4]+$", count),
      text => "1[0-4]+$".r.findFirstIn(text).isDefined.toString,
    ),
  )

  "text functions" should "leave no strings in a large dictionary" in {
    works.foreach { (name, run, want) =>
      withClue(name) {
        val input = encoded
        val before = heap(input)
        val out = run(input)
        heap(input) shouldBe before
        // A null part is left out of concat_ws, so that one has no null.
        val absent = Option.when(name == "concat_ws")("x")
        read(out).zip(cells).forall((got, text) => got == text.map(want).orElse(absent)) shouldBe
          true
        out match
          case text: DictUtf8Column if name != "host" => text.texts.encoded shouldBe true
          case _ =>
      }
    }
  }

  "a compare of two columns" should "read the bytes" in {
    val flipped = encoded.withCodes(codes.reverse, Validity.packed(present.reverse), count)
    val other = cells.reverse
    Vector(
      CompareOp.Eq,
      CompareOp.Ne,
      CompareOp.Lt,
      CompareOp.Le,
      CompareOp.Gt,
      CompareOp.Ge,
      CompareOp.Like,
    ).foreach { op =>
      val input = encoded
      val before = heap(input)
      val out = WideText.compare(input, flipped, op, count)
      heap(input) shouldBe before
      val want = cells.zip(other).map { (left, right) =>
        for
          a <- left
          b <- right
        yield CompareOp.text(op, a, b).toString
      }
      (read(out) == want) shouldBe true
    }
  }

  "rows of text" should "reserve what they hold, and give it back" in {
    val memory = new CountingMemory()
    val input = encoded
    val out = MemoryScope.using(Some(memory))(WideText.upper(input, count))
    memory.used shouldBe 0L
    memory.most should be > heap(out)
    val small = new CountingMemory(heap(out) / 2L)
    a[MemoryLimitExceededException] should be thrownBy
      MemoryScope.using(Some(small))(WideText.upper(input, count))
    small.used shouldBe 0L
  }

  it should "give a text that has no bytes one code" in {
    val half = "a\ud800"
    val out = WideText.concat(constant(half), constant("b"), false, count)
    out.texts.length shouldBe 1
    out.texts(0) shouldBe half + "b"
  }
