package com.ewoodbury.scarlet.parquet

import java.nio.charset.StandardCharsets.UTF_8

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.{DictUtf8Column, WideBatch}
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, MemoryLimitExceededException}
import com.ewoodbury.scarlet.parquet.internal.*
import com.ewoodbury.scarlet.support.CountingMemory

/** A text column that is read as bytes gives the strings that `new String(bytes, UTF_8)` gives. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
class TestTextBuffer extends AnyFlatSpec with Matchers:

  private val random = new Random(29)

  private def column(input: WideInput): WideUtf8 = input.toColumn match
    case found: WideUtf8 => found
    case other => fail(s"not text: ${other.field}")

  private def cells(input: WideInput): Vector[Option[String]] =
    val found = column(input)
    Vector.tabulate(found.length)(row => Option.when(found.present(row))(found.text(row)))

  /** What the engine makes of the column. */
  private def encoded(input: WideInput): Vector[Option[String]] =
    WideBatch
      .encode(WideColumns(Vector(input)))
      .columns
      .collect { case found: DictUtf8Column =>
        Vector.tabulate(found.length)(row =>
          Option.when(found.validity.isValid(row))(found.texts(found.codes(row))),
        )
      }
      .flatten
      .toVector

  private def text(malformed: Boolean): Array[Byte] =
    val length = random.nextInt(12)
    if malformed && random.nextInt(50) == 0 then
      Array.fill[Byte](length)((0xf0 + random.nextInt(16)).toByte)
    else
      // Few letters, so that texts repeat.
      Array
        .fill(length)("aé€😀".codePoints.toArray.apply(random.nextInt(4)))
        .map(Character.toString)
        .mkString
        .getBytes(UTF_8)

  /** Fills a buffer with runs from pages of each form, and gives the rows it should hold. */
  private def filled(malformed: Boolean): (Utf8Buffer, Vector[Option[String]]) =
    val buffer = new Utf8Buffer("v")
    var expected = Vector.empty[Option[String]]
    val dictionaries = Vector.fill(2)(
      Texts.of(Array.fill(1 + random.nextInt(40))(new String(text(false), UTF_8))),
    )
    (0 until 1 + random.nextInt(4)).foreach { _ =>
      val rows = random.nextInt(700)
      val page = random.nextInt(4)
      dictionaries.lift(page % 2).filter(_ => page < 3) match
        case Some(entries) if page == 2 =>
          val codes = Array.fill(rows)(random.nextInt(entries.length))
          buffer.addIndexedStrings(entries, codes, rows, "page")
          expected ++= codes.map(code => Option(entries(code)))
        case found =>
          (0 until rows).foreach { _ =>
            if random.nextInt(9) == 0 then
              buffer.addAbsent()
              expected :+= None
            else
              found match
                case Some(entries) =>
                  val code = random.nextInt(entries.length)
                  buffer.addFromDictionary(entries, code)
                  expected :+= Some(entries(code))
                case None =>
                  val bytes = Array[Byte](1) ++ text(malformed) ++ Array[Byte](2)
                  buffer.add(bytes, 1, bytes.length - 1)
                  expected :+= Some(new String(bytes, 1, bytes.length - 2, UTF_8))
          }
    }
    (buffer, expected)

  Vector(false, true).foreach { malformed =>
    val kind = if malformed then "with malformed bytes" else "of valid bytes"
    s"a text column $kind" should "give the rows of its pages in any mix" in {
      (0 until 60).foreach { _ =>
        val (buffer, expected) = filled(malformed)
        cells(buffer.input) shouldBe expected
        encoded(buffer.input) shouldBe expected
        val values = column(buffer.input)
        values.values.toVector shouldBe expected.map(_.getOrElse(""))
        val rows = expected.indices.filter(_ => random.nextInt(3) == 0).toArray
        val few = rows.take(rows.length / 20)
        Vector(rows, few).foreach { picked =>
          val wanted = picked.toVector.map(expected)
          cells(buffer.select(picked, picked.length)) shouldBe wanted
          encoded(buffer.select(picked, picked.length)) shouldBe wanted
          cells(column(buffer.input).copyRows(picked, picked.length) match
            case copy: WideUtf8 =>
              WideInput.ownedCodedStrings("v", copy.values, copy.present, copy.coded)
            case other => fail(s"not text: ${other.field}")) shouldBe wanted
        }
      }
    }
  }

  "an earlier column" should "not change when more rows are added" in {
    val buffer = new Utf8Buffer("v")
    var expected = Vector.empty[Option[String]]
    val earlier = Vector.fill(6) {
      (0 until 500).foreach { _ =>
        val bytes = text(malformed = false)
        buffer.add(bytes, 0, bytes.length)
        expected :+= Some(new String(bytes, UTF_8))
      }
      (buffer.input, expected)
    }
    earlier.foreach((input, rows) => cells(input) shouldBe rows)
  }

  it should "not change when a page with no dictionary follows" in {
    val buffer = new Utf8Buffer("v")
    val entries = Texts.of(Array("a", "b"))
    // As many rows as the buffer starts with, so that the column is the buffer's own array.
    buffer.addIndexedStrings(entries, Array.fill(16)(1), 16, "page")
    val earlier = buffer.input
    buffer.add("c")
    cells(earlier) shouldBe Vector.fill(16)(Some("b"))
    cells(buffer.input) shouldBe Vector.fill(16)(Some("b")) :+ Some("c")
  }

  private val field = ColumnField("v", ColumnKind.Utf8)
  private val leaf =
    LeafSchema("v", ParquetFormat.TypeByteArray, false, None, None, None, None, None, None)
  private val texts = Array.tabulate(20000)(row => s"a text for only the row $row".getBytes(UTF_8))

  private def reserved(memory: CountingMemory): (Reservation, WideInput) =
    val held = new Reservation(Some(memory))
    val buffer = ColumnBuffer.of(field, leaf, 16, held)
    try
      buffer match
        case found: Utf8Buffer => texts.foreach(text => found.add(text, 0, text.length))
        case other => fail(s"not text: ${other.name}")
      (held, buffer.input)
    catch
      case error: MemoryLimitExceededException =>
        held.close()
        throw error

  "a column of texts that are all different" should "hold little more than their bytes" in {
    val memory = new CountingMemory
    val (held, input) = reserved(memory)
    val size = WideArrays.bytes(Vector(input))
    val bytes = texts.iterator.map(_.length.toLong).sum
    // A code, a start, a hash and a flag for each row.
    size should be < bytes * 8 / 7 + texts.length * 14L
    memory.used should be >= size
    held.close()
    memory.used shouldBe 0L
  }

  it should "be refused at any point, with nothing left reserved" in {
    val whole = new CountingMemory
    reserved(whole)._1.close()
    (1 to 9).foreach { tenths =>
      val memory = new CountingMemory(whole.most * tenths / 10L)
      val _ = the[MemoryLimitExceededException] thrownBy reserved(memory)
      memory.used shouldBe 0L
    }
  }

  it should "leave its texts when a filter keeps few rows" in {
    val buffer = new Utf8Buffer("v")
    texts.foreach(text => buffer.add(text, 0, text.length))
    val rows = Array.tabulate(100)(_ * 200)
    WideArrays.bytes(Vector(buffer.select(rows, rows.length))) should be < 10000L
  }
