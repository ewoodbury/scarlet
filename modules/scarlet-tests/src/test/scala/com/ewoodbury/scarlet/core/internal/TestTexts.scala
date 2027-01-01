package com.ewoodbury.scarlet.core.internal

import java.nio.ByteBuffer
import java.nio.charset.{CharacterCodingException, CodingErrorAction, StandardCharsets}

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Text kept as UTF-8 bytes must hash, measure, and compare exactly like the `String` it is. */
@SuppressWarnings(Array("org.wartremover.warts.All"))
final class TestTexts extends AnyFlatSpec with Matchers:

  private val utf8 = StandardCharsets.UTF_8

  /**
   * Mostly ASCII in a third of the texts, so whole words of ASCII come before other characters.
   */
  private def text(random: Random, most: Int): String =
    val out = new StringBuilder
    val mix = random.nextInt(3)
    (0 until random.nextInt(most + 1)).foreach { _ =>
      val kind = if mix == 0 then 0 else if mix == 1 then random.nextInt(12) else random.nextInt(4)
      val point = kind match
        case 1 => 0x80 + random.nextInt(0x780)
        case 2 => 0x800 + random.nextInt(0xd000)
        case 3 => 0x10000 + random.nextInt(0x100000)
        case _ => random.nextInt(0x80)
      out.append(new String(Character.toChars(point)))
    }
    out.toString

  /** `bytes` inside a larger array, with where it starts. */
  private def inside(random: Random, bytes: Array[Byte]): (Array[Byte], Int) =
    val from = random.nextInt(9)
    val out = new Array[Byte](from + bytes.length + random.nextInt(9))
    random.nextBytes(out)
    System.arraycopy(bytes, 0, out, from, bytes.length)
    (out, from)

  private def decodes(bytes: Array[Byte]): Boolean =
    val decoder = utf8
      .newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
    try
      val _ = decoder.decode(ByteBuffer.wrap(bytes))
      true
    catch case _: CharacterCodingException => false

  private def raw(values: Int*): Array[Byte] = values.map(_.toByte).toArray

  private def add(gather: TextGather, random: Random, bytes: Array[Byte]): Int =
    val (source, from) = inside(random, bytes)
    gather.add(source, from, from + bytes.length)

  /** A page of length-prefixed text, as plain Parquet pages hold it. */
  private def page(texts: Seq[Array[Byte]]): Texts =
    val out = new java.io.ByteArrayOutputStream
    val starts = texts.map { bytes =>
      out.write(ByteBuffer.allocate(4).putInt(bytes.length).array())
      val at = out.size
      out.write(bytes)
      at
    }
    Texts.checked(out.toByteArray, (starts :+ (out.size + 4)).toArray, 4, texts.size)

  "text bytes" should "hash, measure and decode like the string" in {
    val random = new Random(11)
    (0 until 5000).foreach { _ =>
      val value = text(random, 40)
      val bytes = value.getBytes(utf8)
      val (source, from) = inside(random, bytes)
      val until = from + bytes.length
      TextBytes.wellFormed(source, from, until) shouldBe true
      TextBytes.hash(source, from, until) shouldBe value.hashCode
      TextBytes.checkedHash(0, source, from, until).toInt shouldBe value.hashCode
      TextBytes.units(source, from, until) shouldBe value.length
      TextBytes.string(source, from, until) shouldBe value
    }
  }

  they should "be well formed exactly when a strict decoder takes them" in {
    val random = new Random(12)
    val leads = Array(0xc2, 0xe0, 0xe1, 0xed, 0xef, 0xf0, 0xf1, 0xf4, 0x80, 0x9f, 0xa0, 0xbf)
    val made = Seq.fill(20000) {
      Array.fill(random.nextInt(13))(
        (random.nextInt(4) match
          case 0 => random.nextInt(256)
          case 1 => random.nextInt(128)
          case 2 => 0x80 + random.nextInt(64)
          case _ => leads(random.nextInt(leads.length))
        ).toByte,
      )
    }
    val chosen = Seq(
      raw(0xc0, 0x80),
      raw(0xed, 0xa0, 0x80),
      raw(0xf4, 0x90, 0x80, 0x80),
      raw(0xf0, 0x80, 0x80, 0x80),
      raw(0xe0, 0x80, 0x80),
      raw(0xe2, 0x82),
      raw(0x80),
      raw(0xff),
      raw(0xf4, 0x8f, 0xbf, 0xbf),
      raw(0xed, 0x9f, 0xbf),
    )
    val all = chosen ++ made
    all.count(decodes) should (be > 1000 and be < all.size - 1000)
    all.foreach { bytes =>
      withClue(bytes.map(b => f"$b%02x").mkString(" ")) {
        TextBytes.wellFormed(bytes, 0, bytes.length) shouldBe decodes(bytes)
        (TextBytes.checkedHash(0, bytes, 0, bytes.length) >= 0L) shouldBe decodes(bytes)
      }
    }
  }

  "a gather" should "give each text one code and keep earlier results" in {
    val random = new Random(13)
    val gather = new TextGather(4096)
    var earlier = Vector.empty[(Texts, Vector[String])]
    (0 until 6).foreach { _ =>
      val pool = Vector.fill(1 + random.nextInt(900))(text(random, 24))
      val rows = Vector.fill(1 + random.nextInt(4096))(pool(random.nextInt(pool.size)))
      val codes = rows.map(row => add(gather, random, row.getBytes(utf8)))
      val first = rows.distinct
      codes shouldBe rows.map(first.zipWithIndex.toMap)
      val (texts, hashes) = gather.take()
      texts.encoded shouldBe true
      texts.length shouldBe first.size
      hashes.knownDistinct shouldBe true
      hashes.values.toVector shouldBe first.map(_.hashCode)
      first.indices.foreach(code => texts.units(code) shouldBe first(code).length)
      earlier = earlier :+ (texts, first)
    }
    earlier.foreach { case (texts, first) => texts.all.toVector shouldBe first }
  }

  it should "read malformed text like a string does" in {
    val random = new Random(14)
    val gather = new TextGather(200)
    val rows = Vector.tabulate(200) { row =>
      if row == 90 then raw('a', 0xff)
      else if row == 91 then raw('a', 0xfe)
      else text(random, 12).getBytes(utf8)
    }
    val codes = rows.map(add(gather, random, _))
    val (texts, hashes) = gather.take()
    rows.zip(codes).foreach { case (row, code) => texts(code) shouldBe new String(row, utf8) }
    hashes.knownDistinct shouldBe false
    hashes.distinct shouldBe false
    // The next chunk is bytes again.
    add(gather, random, raw('b')) shouldBe 0
    gather.take()._1.encoded shouldBe true
  }

  it should "keep half of a surrogate pair, which has no bytes" in {
    val gather = new TextGather(4)
    val rows = Vector("a", "b\ud800", "?", "b?", "b\ud83d\ude00", "\udc00\ud800")
    val codes = rows.map(gather.add)
    val (texts, _) = gather.take()
    codes.map(texts(_)) shouldBe rows
  }

  private def heap(texts: Texts): Long =
    var sum = 0L
    texts.visit((_, bytes) => sum += bytes)
    sum

  "a large dictionary of bytes" should "keep none of the strings it makes" in {
    val values = Vector.tabulate(20000)(i => s"text é $i")
    val texts = page(values.map(_.getBytes(utf8)))
    val picked =
      Texts.pick(Array(texts), values.indices.map(_.toLong).toArray, values.size, ascii = false)
    Seq(texts, picked).foreach { large =>
      val before = heap(large)
      values.indices.foreach(code => large(code) shouldBe values(code))
      large.keeps shouldBe false
      heap(large) shouldBe before
      large.made(values.size.toLong) should be > values.size * 48L
    }
    texts.all.toVector shouldBe values
    (texts.all eq texts.all) shouldBe true
    texts.made(5L) shouldBe 0L
  }

  it should "share its strings with readers that hold them" in {
    val values = Vector.tabulate(20000)(i => s"text é $i")
    val texts = page(values.map(_.getBytes(utf8)))
    val before = heap(texts)
    val own = texts.keeping
    values.indices.foreach(code => own(code) shouldBe values(code))
    (own(7) eq own(7)) shouldBe true
    // The copy has the strings, and the dictionary of the batches has none.
    heap(texts) shouldBe before
    texts.shared(7) shouldBe values(7)
    (texts.shared(7) eq texts.shared(7)) shouldBe true
    (texts.shared(7) eq own(7)) shouldBe false
  }

  "a small dictionary of bytes" should "make each string once" in {
    val texts = page(Vector("a", "bé").map(_.getBytes(utf8)))
    texts.keeps shouldBe true
    (texts(1) eq texts(1)) shouldBe true
    texts(1) shouldBe "bé"
  }

  "texts of a page" should "agree with the strings" in {
    val random = new Random(15)
    val values = Vector.fill(500)(text(random, 20)).distinct
    val texts = page(values.map(_.getBytes(utf8)))
    val strings = Texts.of(values.toArray)
    val dense = texts.packed
    // Every entry from one of two leaves, in an order of its own.
    val order = random.shuffle(values.indices.toVector)
    val refs = order.zipWithIndex.sortBy(_._1).map((_, at) => at)
    val leaf = page(order.map(values(_).getBytes(utf8)))
    val picked = Texts.pick(
      Array(texts, leaf),
      values.indices.map(i => if i % 2 == 0 then i.toLong else (1L << 32) | refs(i)).toArray,
      values.size,
      ascii = false,
    )
    texts.encoded shouldBe true
    picked.packed.all.toVector shouldBe values
    values.indices.foreach { code =>
      val other = random.nextInt(values.size)
      Seq(texts, dense, strings, picked).foreach { left =>
        left.hash(code) shouldBe values(code).hashCode
        left.units(code) shouldBe values(code).length
        left(code) shouldBe values(code)
        left.indexOf(values(code)) shouldBe code
        Seq(texts, dense, strings, picked).foreach { right =>
          left.same(code, right, code) shouldBe true
          left.same(code, right, other) shouldBe (code == other)
          math.signum(left.compareTo(code, right, other)) shouldBe
            math.signum(TextRule.compare(values(code), values(other)))
        }
      }
    }
    texts.all.toVector shouldBe values
    texts.indexOf("not one of them") shouldBe -1
    texts.indexOf("\ud800") shouldBe -1
    page(Seq(raw('?'))).indexOf("\ud800") shouldBe -1
    page(Seq(raw('a'), raw(0xff))).encoded shouldBe false
  }

  "Texts.compare" should "match TextRule.compare across byte, packed, picked, and string forms" in {
    val values = Vector(
      "",
      "a",
      "aa",
      "b",
      "\u007f",
      "\u00e9",
      "\u20ac",
      "\uffff",
      "\ud83d\ude00",
      "\ud83d\ude01",
    )
    val texts = page(values.map(_.getBytes(utf8)))
    val dense = texts.packed
    val strings = Texts.of(values.toArray)
    val leaf = page(values.reverse.map(_.getBytes(utf8)))
    val picked = Texts.pick(
      Array(texts, leaf),
      values.indices
        .map(i => if i % 2 == 0 then i.toLong else (1L << 32) | (values.size - 1 - i).toLong)
        .toArray,
      values.size,
      ascii = false,
    )
    Seq(texts, dense, strings, picked).foreach { repr =>
      for
        i <- values.indices
        j <- values.indices
      do
        math.signum(repr.compare(i, j)) shouldBe math.signum(
          TextRule.compare(values(i), values(j)),
        )
    }
  }
