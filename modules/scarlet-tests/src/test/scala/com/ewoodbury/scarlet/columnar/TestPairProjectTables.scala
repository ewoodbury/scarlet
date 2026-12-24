package com.ewoodbury.scarlet.columnar
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ListBuffer

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/**
 * Int, long, and string pair project cases. Each expected cell, refusal, and call count is the one
 * the old suite asserted.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Var",
  ),
)
class TestPairProjectTables extends AnyFlatSpec with Matchers:

  "IntPairProject" should "publish an empty slice without calling the function" in {
    val batch = BatchCodec.intPairs(Seq((1, 10), (2, 20)))
    val calls = new AtomicInteger
    val out = IntPairProject.project(batch, 2, 0, intCounting(calls, intKeep))
    out.length shouldBe 0
    calls.get() shouldBe 0
    val key = intIntColumn(out, 0)
    val value = intIntColumn(out, 1)
    key.validity.words should not be theSameInstanceAs(value.validity.words)
  }

  it should "map the slice that starts after the first row" in {
    val batch = BatchCodec.intPairs(Seq((1, 10), (2, 20), (3, 30), (4, 40)))
    val calls = new AtomicInteger
    val out = IntPairProject.project(batch, 1, 2, intCounting(calls, intShift))
    calls.get() shouldBe 2
    out.length shouldBe 2
    intCells(out) shouldBe Seq("3:21", "4:31")
  }

  it should "decline a null, a non-pair, and a non-int cell" in {
    val batch = BatchCodec.intPairs(Seq((1, 10)))
    val messages = Seq(intConstant(intNullResult), intConstant("no"), intConstant((1L, 2))).map {
      mapper =>
        val thrown = intercept[ColumnarFallback] {
          IntPairProject.project(batch, 0, 1, mapper)
        }
        thrown.getMessage
    }
    messages.foreach(_.startsWith("pair map did not stay (Int, Int)") shouldBe true)
  }

  it should "call the function on a null key, a null value, and both" in {
    val batch = NullableCodec.nullableIntPairs(
      Seq(
        (Some(1), Some(10)),
        (None, Some(20)),
        (Some(3), None),
        (None, None),
      ),
    )
    val calls = new AtomicInteger
    val out = IntPairProject.project(batch, 0, 4, intAdaptCounted(calls, intRewriteNull))
    calls.get() shouldBe 4
    intCells(out) shouldBe Seq("2:10", "7:20", "4:null", "7:null")
  }

  it should "give a null result key its own validity words" in {
    val length = 3
    val held = Validity.allValid(length)
    val before = held.words.clone()
    val batch = BatchCodec.intPairs(Seq((1, 10), (2, 20), (3, 30)))
    val out = IntPairProject.project(batch, 0, length, intDropKey(2))
    val key = intIntColumn(out, 0)
    val value = intIntColumn(out, 1)
    key.isValid(0) shouldBe true
    key.isValid(1) shouldBe false
    key.isValid(2) shouldBe true
    value.isValid(0) shouldBe true
    value.isValid(1) shouldBe true
    value.isValid(2) shouldBe true
    key.validity.words should not be theSameInstanceAs(value.validity.words)
    key.validity.words should not be theSameInstanceAs(held.words)
    value.validity.words should not be theSameInstanceAs(held.words)
    held.words.toSeq shouldBe before.toSeq
    intCells(out) shouldBe Seq("1:10", "null:20", "3:30")
  }

  private def intKeep(key: Int, value: Int): (Int, Int) = (key, value)

  private def intShift(key: Int, value: Int): (Int, Int) = (key + 1, value + 1)

  /** A null key becomes 7. A present key is incremented. A null value stays null. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Throw",
    ),
  )
  private def intRewriteNull(pair: (Int, Int)): (Int, Int) =
    val product = pair.asInstanceOf[Product]
    val value = product.productElement(1)
    product.productElement(0) match
      case null => intErased(7, value)
      case present: Int => intErased(present + 1, value)
      case other => throw new IllegalArgumentException(s"pair map saw $other")

  /** Dense input. Key `dropped` becomes null. The value stays. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def intDropKey(dropped: Int): IntPairProject.IntPairMap =
    new IntPairProject.IntPairMap:
      def apply(key: Int, value: Int): Any =
        if (key == dropped) then intErased(null, Int.box(value)) else (key, value)
      def applyNullValue(key: Int): Any = apply(key, 0)
      def applyNullKey(value: Int): Any = apply(0, value)
      def applyNulls(): Any = intErased(null, null)

  /**
   * Passes the pair through. `pair._1` would unbox a null key before [[intRewriteNull]] sees it.
   */
  private def intAdaptCounted(
      calls: AtomicInteger,
      fn: ((Int, Int)) => (Int, Int),
  ): IntPairProject.IntPairMap =
    IntPairProject.adapt((pair: (Int, Int)) => {
      calls.incrementAndGet()
      fn(pair)
    })

  private def intCounting(
      calls: AtomicInteger,
      fn: (Int, Int) => (Int, Int),
  ): IntPairProject.IntPairMap =
    IntPairProject.adapt((pair: (Int, Int)) => {
      calls.incrementAndGet()
      fn(pair._1, pair._2)
    })

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def intNullResult: Any = null

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def intConstant(result: Any): IntPairProject.IntPairMap =
    new IntPairProject.IntPairMap:
      def apply(key: Int, value: Int): Any = result
      def applyNullValue(key: Int): Any = result
      def applyNullKey(value: Int): Any = result
      def applyNulls(): Any = result

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def intErased(key: Any, value: Any): (Int, Int) =
    Tuple2(key, value).asInstanceOf[(Int, Int)]

  @SuppressWarnings(Array("org.wartremover.warts.SeqApply"))
  private def intIntColumn(batch: ColumnBatch, ordinal: Int): Int32Column =
    batch.columns(ordinal) match
      case column: Int32Column => column
      case other => fail(s"column $ordinal was ${other.getClass.getName}")

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def intCells(batch: ColumnBatch): Seq[String] =
    BatchCodec.decodeIntPairsPreservingAbsence(batch, batch.length).map { row =>
      val product = row.asInstanceOf[Product]
      String.valueOf(product.productElement(0)) + ":" + String.valueOf(product.productElement(1))
    }

  "LongPairProject" should "publish an empty slice without calling the function" in {
    val batch = BatchCodec.longPairs(Seq((1L, 10L), (2L, 20L)))
    val calls = new AtomicInteger
    val out = LongPairProject.project(batch, 2, 0, longCounting(calls, longKeep))
    out.length shouldBe 0
    calls.get() shouldBe 0
    val key = longLongColumn(out, 0)
    val value = longLongColumn(out, 1)
    key.validity.words should not be theSameInstanceAs(value.validity.words)
  }

  it should "map the slice that starts after the first row" in {
    val batch = BatchCodec.longPairs(Seq((1L, 10L), (2L, 20L), (3L, 30L), (4L, 40L)))
    val calls = new AtomicInteger
    val out = LongPairProject.project(batch, 1, 2, longCounting(calls, longShift))
    calls.get() shouldBe 2
    out.length shouldBe 2
    longCells(out) shouldBe Seq("3:21", "4:31")
  }

  it should "decline a null, a non-pair, and a non-long cell" in {
    val batch = BatchCodec.longPairs(Seq((1L, 10L)))
    val messages =
      Seq(longConstant(longNullResult), longConstant("no"), longConstant((1, 2))).map { mapper =>
        val thrown = intercept[ColumnarFallback] {
          LongPairProject.project(batch, 0, 1, mapper)
        }
        thrown.getMessage
      }
    messages.foreach(_.startsWith("pair map did not stay (Long, Long)") shouldBe true)
  }

  it should "call the function on a null key, a null value, and both" in {
    val batch = nullableLongPairs(
      Seq(
        (Some(1L), Some(10L)),
        (None, Some(20L)),
        (Some(3L), None),
        (None, None),
      ),
    )
    val calls = new AtomicInteger
    val out = LongPairProject.project(batch, 0, 4, longAdaptCounted(calls, longRewriteNull))
    calls.get() shouldBe 4
    longCells(out) shouldBe Seq("2:10", "7:20", "4:null", "7:null")
  }

  it should "give a null result key its own validity words" in {
    val length = 3
    val held = Validity.allValid(length)
    val before = held.words.clone()
    val batch = BatchCodec.longPairs(Seq((1L, 10L), (2L, 20L), (3L, 30L)))
    val out = LongPairProject.project(batch, 0, length, longDropKey(2L))
    val key = longLongColumn(out, 0)
    val value = longLongColumn(out, 1)
    key.isValid(0) shouldBe true
    key.isValid(1) shouldBe false
    key.isValid(2) shouldBe true
    value.isValid(0) shouldBe true
    value.isValid(1) shouldBe true
    value.isValid(2) shouldBe true
    key.validity.words should not be theSameInstanceAs(value.validity.words)
    key.validity.words should not be theSameInstanceAs(held.words)
    value.validity.words should not be theSameInstanceAs(held.words)
    held.words.toSeq shouldBe before.toSeq
    longCells(out) shouldBe Seq("1:10", "null:20", "3:30")
  }

  it should "reduce present pairs and a null value without publishing a column" in {
    val batch = nullableLongPairs(
      Seq(
        (Some(1L), Some(10L)),
        (None, Some(20L)),
        (Some(3L), None),
        (None, None),
      ),
    )
    val calls = new AtomicInteger
    val sink = new RecordingSink
    LongPairProject.resetPublishedForTest()
    LongPairProject.visitPairs(batch, 0, 4, longAdaptCounted(calls, projectNulls), sink)
    calls.get() shouldBe 4
    sink.present.toSeq shouldBe Seq((2L, 10L))
    sink.missing.toSeq shouldBe Seq(4L)
    LongPairProject.publishedForTest shouldBe 0

    val dense = BatchCodec.longPairs(Seq((1L, 10L), (2L, 20L)))
    val denseSink = new RecordingSink
    val denseCalls = new AtomicInteger
    LongPairProject.visitPairs(dense, 0, 2, longCounting(denseCalls, longShift), denseSink)
    denseCalls.get() shouldBe 2
    denseSink.present.toSeq shouldBe Seq((2L, 11L), (3L, 21L))
    denseSink.missing.toList shouldBe List.empty[Long]
    LongPairProject.visitPairs(dense, 2, 0, longCounting(denseCalls, longShift), denseSink)
    denseCalls.get() shouldBe 2
    LongPairProject.publishedForTest shouldBe 0

    val dropped = new RecordingSink
    LongPairProject.visitPairs(
      BatchCodec.longPairs(Seq((1L, 10L), (2L, 20L))),
      0,
      2,
      longDropKey(2L),
      dropped,
    )
    dropped.present.toSeq shouldBe Seq((1L, 10L))
    dropped.missing.toList shouldBe List.empty[Long]

    val thrown = intercept[ColumnarFallback] {
      LongPairProject.visitPairs(dense, 0, 1, longConstant(longNullResult), new RecordingSink)
    }
    thrown.getMessage should startWith("pair map did not stay (Long, Long)")
  }

  /** A present key is incremented. A null key stays null. A null value stays null. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Throw",
    ),
  )
  private def projectNulls(pair: (Long, Long)): (Long, Long) =
    val product = pair.asInstanceOf[Product]
    val value = product.productElement(1)
    product.productElement(0) match
      case null => longErased(null, value)
      case present: Long => longErased(present + 1L, value)
      case other => throw new IllegalArgumentException(s"pair map saw $other")

  // The sink interface is imperative: add and addMissing append.
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private final class RecordingSink extends LongPairProject.LongPairSink:
    val present: ListBuffer[(Long, Long)] = ListBuffer.empty
    val missing: ListBuffer[Long] = ListBuffer.empty
    def add(key: Long, value: Long): Unit =
      val _ = present.addOne((key, value))
    def addMissing(key: Long): Unit =
      val _ = missing.addOne(key)

  private def longKeep(key: Long, value: Long): (Long, Long) = (key, value)

  private def longShift(key: Long, value: Long): (Long, Long) = (key + 1L, value + 1L)

  /** A null key becomes 7. A present key is incremented. A null value stays null. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Throw",
    ),
  )
  private def longRewriteNull(pair: (Long, Long)): (Long, Long) =
    val product = pair.asInstanceOf[Product]
    val value = product.productElement(1)
    product.productElement(0) match
      case null => longErased(7L, value)
      case present: Long => longErased(present + 1L, value)
      case other => throw new IllegalArgumentException(s"pair map saw $other")

  /** Dense input. Key `dropped` becomes null. The value stays. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Equals",
      "org.wartremover.warts.Null",
    ),
  )
  private def longDropKey(dropped: Long): LongPairProject.LongPairMap =
    new LongPairProject.LongPairMap:
      def apply(key: Long, value: Long): Any =
        if (key == dropped) then longErased(null, Long.box(value)) else (key, value)
      def applyNullValue(key: Long): Any = apply(key, 0L)
      def applyNullKey(value: Long): Any = apply(0L, value)
      def applyNulls(): Any = longErased(null, null)

  /**
   * Passes the pair through. `pair._1` would unbox a null key before [[longRewriteNull]] sees it.
   */
  private def longAdaptCounted(
      calls: AtomicInteger,
      fn: ((Long, Long)) => (Long, Long),
  ): LongPairProject.LongPairMap =
    LongPairProject.adapt((pair: (Long, Long)) => {
      calls.incrementAndGet()
      fn(pair)
    })

  private def longCounting(
      calls: AtomicInteger,
      fn: (Long, Long) => (Long, Long),
  ): LongPairProject.LongPairMap =
    LongPairProject.adapt((pair: (Long, Long)) => {
      calls.incrementAndGet()
      fn(pair._1, pair._2)
    })

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def longNullResult: Any = null

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def longConstant(result: Any): LongPairProject.LongPairMap =
    new LongPairProject.LongPairMap:
      def apply(key: Long, value: Long): Any = result
      def applyNullValue(key: Long): Any = result
      def applyNullKey(value: Long): Any = result
      def applyNulls(): Any = result

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def longErased(key: Any, value: Any): (Long, Long) =
    Tuple2(key, value).asInstanceOf[(Long, Long)]

  @SuppressWarnings(Array("org.wartremover.warts.SeqApply"))
  private def longLongColumn(batch: ColumnBatch, ordinal: Int): Int64Column =
    batch.columns(ordinal) match
      case column: Int64Column => column
      case other => fail(s"column $ordinal was ${other.getClass.getName}")

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def longCells(batch: ColumnBatch): Seq[String] =
    BatchCodec.decodeLongPairs(batch, batch.length).map { row =>
      val product = row.asInstanceOf[Product]
      String.valueOf(product.productElement(0)) + ":" + String.valueOf(product.productElement(1))
    }

  private def nullableLongPairs(rows: Seq[(Option[Long], Option[Long])]): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(
        Int64Column.fromNullable(rows.map(_._1)),
        Int64Column.fromNullable(rows.map(_._2)),
      ),
      rows.length,
    )

  "StringPairProject" should "publish an empty slice without calling the function" in {
    val batch = BatchCodec.stringIntPairs(Seq("a" -> 1, "b" -> 2))
    val calls = new AtomicInteger
    StringPairProject.resetPublishedForTest()
    val out = StringPairProject.project(batch, 2, 0, stringCounting(calls, stringKeep))
    out.length shouldBe 0
    calls.get() shouldBe 0
    StringPairProject.publishedForTest shouldBe 1
    val key = stringUtf8(out)
    val value = stringIntColumn(out, 1)
    key.validity.words should not be theSameInstanceAs(value.validity.words)
  }

  it should "map the slice that starts after the first row" in {
    val batch = BatchCodec.stringIntPairs(Seq("a" -> 1, "b" -> 2, "c" -> 3, "d" -> 4))
    val calls = new AtomicInteger
    val out = StringPairProject.project(batch, 1, 2, stringCounting(calls, stringShift))
    calls.get() shouldBe 2
    out.length shouldBe 2
    stringCells(out) shouldBe Seq("b!:3", "c!:4")
  }

  it should "decline a null, a non-pair, and a cell that is not a string or an int" in {
    val batch = BatchCodec.stringIntPairs(Seq("a" -> 1))
    StringPairProject.resetPublishedForTest()
    val messages = Seq(
      stringConstant(stringNullResult),
      stringConstant("no"),
      stringConstant((1, 2)),
      stringConstant(("a", 1L)),
    )
      .map { mapper =>
        val thrown = intercept[ColumnarFallback] {
          StringPairProject.project(batch, 0, 1, mapper)
        }
        thrown.getMessage
      }
    messages.foreach(_ should startWith("pair map did not stay (String, Int)"))
    StringPairProject.publishedForTest shouldBe 0
  }

  it should "call the function on a null key, a null value, and both" in {
    val batch = nullablePairs(
      Seq(
        (Some("a"), Some(1)),
        (None, Some(9)),
        (Some(""), None),
        (None, None),
      ),
    )
    val calls = new AtomicInteger
    val out = StringPairProject.project(batch, 0, 4, stringAdaptCounted(calls, stringRewriteNull))
    calls.get() shouldBe 4
    stringCells(out) shouldBe Seq("a!:1", "n:9", "!:null", "n:null")
  }

  it should "keep an empty string present, including when its code is zero" in {
    val batch = BatchCodec.stringIntPairs(Seq("" -> 4, "a" -> 5))
    val out = StringPairProject.project(batch, 0, 2, stringCounting(new AtomicInteger, stringKeep))
    val keys = stringUtf8(out)
    keys.isValid(0) shouldBe true
    keys.isValid(1) shouldBe true
    keys.codes(0) shouldBe 0
    keys.dictionary(0) shouldBe ""
    stringCells(out) shouldBe Seq(":4", "a:5")
  }

  it should "keep the two accented forms as different dictionary entries" in {
    val composed = "é"
    val decomposed = "e\u0301"
    val batch = BatchCodec.stringIntPairs(Seq(composed -> 1, decomposed -> 2, composed -> 3))
    val out = StringPairProject.project(batch, 0, 3, stringCounting(new AtomicInteger, stringKeep))
    val dictionary = stringUtf8(out).dictionary
    dictionary.toSeq shouldBe Seq(composed, decomposed)
    dictionary(0) should not be dictionary(1)
  }

  it should "give a null result key its own validity words" in {
    val length = 3
    val held = Validity.allValid(length)
    val before = held.words.clone()
    val batch = BatchCodec.stringIntPairs(Seq("a" -> 1, "b" -> 2, "c" -> 3))
    val out = StringPairProject.project(batch, 0, length, stringDropKey("b"))
    val key = stringUtf8(out)
    val value = stringIntColumn(out, 1)
    key.isValid(0) shouldBe true
    key.isValid(1) shouldBe false
    key.isValid(2) shouldBe true
    value.isValid(0) shouldBe true
    value.isValid(1) shouldBe true
    value.isValid(2) shouldBe true
    key.validity.words should not be theSameInstanceAs(value.validity.words)
    key.validity.words should not be theSameInstanceAs(held.words)
    value.validity.words should not be theSameInstanceAs(held.words)
    held.words.toSeq shouldBe before.toSeq
    stringCells(out) shouldBe Seq("a:1", "null:2", "c:3")
  }

  it should "give each output batch its own dictionary" in {
    val batch = BatchCodec.stringIntPairs(Seq("a" -> 1, "b" -> 2))
    val input = stringUtf8(batch).dictionary
    val snapshot = input.toSeq
    val first =
      StringPairProject.project(batch, 0, 2, stringCounting(new AtomicInteger, stringShift))
    val second =
      StringPairProject.project(batch, 0, 2, stringCounting(new AtomicInteger, stringShift))
    val left = stringUtf8(first).dictionary
    val right = stringUtf8(second).dictionary
    left should not be theSameInstanceAs(right)
    left should not be theSameInstanceAs(input)
    right should not be theSameInstanceAs(input)
    input.toSeq shouldBe snapshot
    left.toSeq shouldBe Seq("a!", "b!")
    right.toSeq shouldBe Seq("a!", "b!")
  }

  private def stringKeep(key: String, value: Int): (String, Int) = (key, value)

  private def stringShift(key: String, value: Int): (String, Int) = (key + "!", value + 1)

  /** A null key becomes `n`. A present key gains `!`. A null value stays null. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Throw",
    ),
  )
  private def stringRewriteNull(pair: (String, Int)): (String, Int) =
    val product = pair.asInstanceOf[Product]
    val value = product.productElement(1)
    product.productElement(0) match
      case null => stringErased("n", value)
      case present: String => stringErased(present + "!", value)
      case other => throw new IllegalArgumentException(s"pair map saw $other")

  /** Dense input. Key `dropped` becomes null. The value stays. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Equals",
      "org.wartremover.warts.Null",
    ),
  )
  private def stringDropKey(dropped: String): StringPairProject.StringPairMap =
    new StringPairProject.StringPairMap:
      def apply(key: String, value: Int): Any =
        if (key == dropped) then stringErased(null, Integer.valueOf(value)) else (key, value)
      def applyNullValue(key: String): Any = stringErased(key, null)
      def applyNullKey(value: Int): Any = stringErased(null, Integer.valueOf(value))
      def applyNulls(): Any = stringErased(null, null)

  /**
   * Passes the pair through. `pair._1` would unbox a null key before [[stringRewriteNull]] sees
   * it.
   */
  private def stringAdaptCounted(
      calls: AtomicInteger,
      fn: ((String, Int)) => (String, Int),
  ): StringPairProject.StringPairMap =
    StringPairProject.adapt((pair: (String, Int)) => {
      calls.incrementAndGet()
      fn(pair)
    })

  private def stringCounting(
      calls: AtomicInteger,
      fn: (String, Int) => (String, Int),
  ): StringPairProject.StringPairMap =
    StringPairProject.adapt((pair: (String, Int)) => {
      calls.incrementAndGet()
      fn(pair._1, pair._2)
    })

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def stringNullResult: Any = null

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def stringConstant(result: Any): StringPairProject.StringPairMap =
    new StringPairProject.StringPairMap:
      def apply(key: String, value: Int): Any = result
      def applyNullValue(key: String): Any = result
      def applyNullKey(value: Int): Any = result
      def applyNulls(): Any = result

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def stringErased(key: Any, value: Any): (String, Int) =
    Tuple2(key, value).asInstanceOf[(String, Int)]

  @SuppressWarnings(Array("org.wartremover.warts.SeqApply"))
  private def stringUtf8(batch: ColumnBatch): DictUtf8Column =
    batch.columns(0) match
      case column: DictUtf8Column => column
      case other => fail(s"column 0 was ${other.getClass.getName}")

  @SuppressWarnings(Array("org.wartremover.warts.SeqApply"))
  private def stringIntColumn(batch: ColumnBatch, ordinal: Int): Int32Column =
    batch.columns(ordinal) match
      case column: Int32Column => column
      case other => fail(s"column $ordinal was ${other.getClass.getName}")

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def stringCells(batch: ColumnBatch): Seq[String] =
    BatchCodec.decodeStringPairs(batch).map { row =>
      val product = row.asInstanceOf[Product]
      String.valueOf(product.productElement(0)) + ":" + String.valueOf(product.productElement(1))
    }

  private def nullablePairs(rows: Seq[(Option[String], Option[Int])]): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int32),
      Vector(
        DictUtf8Column.fromNullable(rows.map(_._1)),
        Int32Column.fromNullable(rows.map(_._2)),
      ),
      rows.length,
    )
