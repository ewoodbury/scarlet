package com.ewoodbury.scarlet.columnar

import scala.collection.immutable.ArraySeq

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{DoubleArrays, IntArrays, IntPairArrays, LongPairArrays}
import com.ewoodbury.scarlet.execution.SuiteFixtures.*

class TestColumnBatch extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def afterEach(): Unit =
    ColumnMetrics.restore(NoOpSink)
    ()

  "primitive batches" should "roundtrip ints, longs, floats, bools, and int pairs" in {
    BatchCodec.decodeInts(BatchCodec.ints(Seq(1, -2, 0))) shouldBe Seq(1, -2, 0)
    BatchCodec.decodeLongs(BatchCodec.longs(Seq(1L, Long.MinValue))) shouldBe Seq(
      1L,
      Long.MinValue,
    )
    BatchCodec.decodeFloat64s(BatchCodec.float64s(Seq(1.5, -0.25))) shouldBe Seq(1.5, -0.25)
    BatchCodec
      .decodeBools(BatchCodec.bools(Seq(true, false, true))) shouldBe Seq(true, false, true)
    BatchCodec.decodeBools(BatchCodec.bools(Iterable(true, false))) shouldBe Seq(true, false)
    BatchCodec.decodeIntPairs(BatchCodec.intPairs(Seq((1, 2), (3, 4)))) shouldBe Seq(
      (1, 2),
      (3, 4),
    )
  }

  it should "roundtrip empty sequences" in {
    BatchCodec.decodeInts(BatchCodec.ints(Seq.empty[Int])) shouldBe Seq.empty[Int]
    BatchCodec.decodeLongs(BatchCodec.longs(Seq.empty[Long])) shouldBe Seq.empty[Long]
    BatchCodec.decodeIntPairs(BatchCodec.intPairs(Seq.empty[(Int, Int)])) shouldBe
      Seq.empty[(Int, Int)]
    BatchCodec.decodeInts(BatchCodec.ints(new ArraySeq.ofInt(Array.empty[Int]))) shouldBe
      Seq.empty[Int]
    BatchCodec.decodeFloat64s(
      BatchCodec.float64s(new ArraySeq.ofDouble(Array.empty[Double])),
    ) shouldBe Seq.empty[Double]
    BatchCodec.decodeBools(BatchCodec.bools(new ArraySeq.ofBoolean(Array.empty[Boolean]))) shouldBe
      Seq.empty[Boolean]
    BatchCodec.decodeIntPairs(BatchCodec.intPairs(Array.empty[Int], Array.empty[Int])) shouldBe
      Seq.empty[(Int, Int)]
  }

  it should "copy a primitive int array into the column" in {
    val raw = Array(1, -2, 0)
    ColumnMetrics.withSink(new CountingSink) {
      val batch = BatchCodec.ints(new ArraySeq.ofInt(raw))
      val boxed = BatchCodec.ints(Seq(1, -2, 0))
      ColumnMetrics.primitiveEncodeCount shouldBe 1L
      val column = int32(batch)

      column.values should not be theSameInstanceAs(raw)
      raw(0) = 99
      BatchCodec.decodeInts(batch) shouldBe Seq(1, -2, 0)
      BatchCodec.decodeInts(boxed) shouldBe Seq(1, -2, 0)
    }
  }

  it should "copy an owned int array on the primitive path" in {
    val raw = Array(1, -2, 0)
    val owned = IntArrays(raw)
    ColumnMetrics.withSink(new CountingSink) {
      val batch = BatchCodec.copiedInts(owned.values)
      ColumnMetrics.primitiveEncodeCount shouldBe 1L
      val column = int32(batch)

      column.values should not be theSameInstanceAs(owned.values)
      owned.values(0) = 99
      BatchCodec.decodeInts(batch) shouldBe Seq(1, -2, 0)
    }
  }

  it should "copy a primitive long array into the column" in {
    val raw = Array(1L, Long.MinValue, 0L)
    ColumnMetrics.withSink(new CountingSink) {
      val batch = BatchCodec.longs(new ArraySeq.ofLong(raw))
      val boxed = BatchCodec.longs(Seq(1L, Long.MinValue, 0L))
      ColumnMetrics.primitiveEncodeCount shouldBe 1L
      val column = int64(batch)

      column.values should not be theSameInstanceAs(raw)
      raw(0) = 99L
      BatchCodec.decodeLongs(batch) shouldBe Seq(1L, Long.MinValue, 0L)
      BatchCodec.decodeLongs(boxed) shouldBe Seq(1L, Long.MinValue, 0L)
    }
  }

  it should "copy an owned long array on the primitive path" in {
    val raw = Array(1L, -2L, 0L)
    ColumnMetrics.withSink(new CountingSink) {
      val batch = BatchCodec.copiedLongs(raw)
      ColumnMetrics.primitiveEncodeCount shouldBe 1L
      val column = int64(batch)

      column.values should not be theSameInstanceAs(raw)
      raw(0) = 99L
      BatchCodec.decodeLongs(batch) shouldBe Seq(1L, -2L, 0L)
    }
  }

  it should "copy a primitive boolean array into the column" in {
    val raw = Array(true, false, true)
    ColumnMetrics.withSink(new CountingSink) {
      val batch = BatchCodec.bools(new ArraySeq.ofBoolean(raw))
      val boxed = BatchCodec.bools(Seq(true, false, true))
      ColumnMetrics.primitiveEncodeCount shouldBe 1L

      raw(0) = false
      BatchCodec.decodeBools(batch) shouldBe Seq(true, false, true)
      BatchCodec.decodeBools(boxed) shouldBe Seq(true, false, true)
    }
  }

  it should "copy an owned boolean array on the primitive path" in {
    val raw = Array(true, false, true)
    ColumnMetrics.withSink(new CountingSink) {
      val batch = BatchCodec.copiedBools(raw)
      ColumnMetrics.primitiveEncodeCount shouldBe 1L

      raw(0) = false
      BatchCodec.decodeBools(batch) shouldBe Seq(true, false, true)
    }
  }

  it should "copy a primitive double array into the column" in {
    val raw = Array(1.5, -0.25)
    ColumnMetrics.withSink(new CountingSink) {
      val batch = BatchCodec.float64s(new ArraySeq.ofDouble(raw))
      val boxed = BatchCodec.float64s(Seq(1.5, -0.25))
      ColumnMetrics.primitiveEncodeCount shouldBe 1L
      val column = float64(batch)

      column.values should not be theSameInstanceAs(raw)
      raw(0) = 9.0
      BatchCodec.decodeFloat64s(batch) shouldBe Seq(1.5, -0.25)
      BatchCodec.decodeFloat64s(boxed) shouldBe Seq(1.5, -0.25)
    }
  }

  it should "copy an owned double array on the primitive path" in {
    val raw = Array(1.5, -0.25)
    val owned = DoubleArrays(raw)
    ColumnMetrics.withSink(new CountingSink) {
      val batch = BatchCodec.copiedFloat64s(owned.values)
      ColumnMetrics.primitiveEncodeCount shouldBe 1L
      val column = float64(batch)

      column.values should not be theSameInstanceAs(owned.values)
      owned.values(0) = 9.0
      BatchCodec.decodeFloat64s(batch) shouldBe Seq(1.5, -0.25)
    }
  }

  it should "copy primitive int-pair arrays into the columns" in {
    val keys = Array(1, 2)
    val values = Array(10, 20)
    val owned = IntPairArrays(keys, values)
    ColumnMetrics.withSink(new CountingSink) {
      val checked = BatchCodec.intPairs(keys, values)
      val copied = BatchCodec.copiedIntPairs(owned.keys, owned.values)
      val boxed = BatchCodec.intPairs(Seq((1, 10), (2, 20)))
      ColumnMetrics.primitiveEncodeCount shouldBe 2L
      val (left, right) = intPair(checked)
      val (copiedLeft, copiedRight) = intPair(copied)

      left.values should not be theSameInstanceAs(keys)
      right.values should not be theSameInstanceAs(values)
      left.values should not be theSameInstanceAs(owned.keys)
      copiedLeft.values should not be theSameInstanceAs(owned.keys)
      copiedRight.values should not be theSameInstanceAs(owned.values)
      keys(0) = 7
      values(1) = 8
      owned.keys(0) = 7
      owned.values(1) = 8
      BatchCodec.decodeIntPairs(checked) shouldBe Seq((1, 10), (2, 20))
      BatchCodec.decodeIntPairs(copied) shouldBe Seq((1, 10), (2, 20))
      BatchCodec.decodeIntPairs(boxed) shouldBe Seq((1, 10), (2, 20))
      val caught = intercept[IllegalArgumentException] {
        BatchCodec.intPairs(Array(1), Array.empty[Int])
      }
      caught.getMessage shouldBe s"requirement failed: ${IntPairArrays.LengthMismatch}"
      val ownedUnequal = intercept[IllegalArgumentException] {
        BatchCodec.copiedIntPairs(Array(1), Array(10, 20))
      }
      ownedUnequal.getMessage shouldBe s"requirement failed: ${IntPairArrays.LengthMismatch}"
    }
  }

  it should "copy primitive long-pair arrays into the columns" in {
    val keys = Array(1L, Long.MinValue)
    val values = Array(10L, Long.MaxValue)
    val owned = LongPairArrays(keys, values)
    ColumnMetrics.withSink(new CountingSink) {
      val copied = BatchCodec.copiedLongPairs(owned.keys, owned.values)
      ColumnMetrics.primitiveEncodeCount shouldBe 1L
      val (left, right) = longPair(copied)

      left.values should not be theSameInstanceAs(owned.keys)
      right.values should not be theSameInstanceAs(owned.values)
      keys(0) = 7L
      values(1) = 8L
      owned.keys(0) = 7L
      owned.values(1) = 8L
      BatchCodec.decodeLongPairs(copied) shouldBe Seq((1L, 10L), (Long.MinValue, Long.MaxValue))
      LongPairArrays.LengthMismatch shouldBe IntPairArrays.LengthMismatch
      val caught = intercept[IllegalArgumentException] {
        BatchCodec.copiedLongPairs(Array(1L), Array.empty[Long])
      }
      caught.getMessage shouldBe s"requirement failed: ${LongPairArrays.LengthMismatch}"
    }
  }

  // Sequential nesting. Overlapping restores are last-writer-wins and are not what this checks.
  // The identity assertion stays inside the try so a failure still restores `previous`.
  it should "restore the previous sink when the body throws" in {
    val outer = new CountingSink
    val previous = ColumnMetrics.install(outer)
    try
      previous should be theSameInstanceAs NoOpSink
      val inner = new CountingSink
      val thrown = intercept[IllegalStateException] {
        ColumnMetrics.withSink[Unit](inner) {
          val recorded = BatchCodec.copiedInts(Array(1, 2))
          recorded.length shouldBe 2
          throw new IllegalStateException("metrics body failed")
        }
      }
      thrown.getMessage shouldBe "metrics body failed"
      inner.primitiveEncodeCount shouldBe 1L
      inner.batchCount shouldBe 1L
      ColumnMetrics.primitiveEncodeCount shouldBe 0L
      val again = BatchCodec.copiedInts(Array(3))
      again.length shouldBe 1
      ColumnMetrics.primitiveEncodeCount shouldBe 1L
      ColumnMetrics.batchCount shouldBe 1L
      outer.primitiveEncodeCount shouldBe 1L
      inner.primitiveEncodeCount shouldBe 1L
    finally ColumnMetrics.restore(previous)
  }

  it should "restore the previous sink when the body returns" in {
    val sentinel = new CountingSink
    val previous = ColumnMetrics.install(sentinel)
    try
      val inner = new CountingSink
      val recorded = ColumnMetrics.withSink(inner) {
        BatchCodec.copiedInts(Array(1, 2))
      }
      recorded.length shouldBe 2
      inner.primitiveEncodeCount shouldBe 1L
      inner.batchCount shouldBe 1L
      ColumnMetrics.primitiveEncodeCount shouldBe 0L
      val again = BatchCodec.copiedInts(Array(3))
      again.length shouldBe 1
      ColumnMetrics.primitiveEncodeCount shouldBe 1L
      ColumnMetrics.batchCount shouldBe 1L
      sentinel.primitiveEncodeCount shouldBe 1L
      sentinel.batchCount shouldBe 1L
      inner.primitiveEncodeCount shouldBe 1L
      val displaced = ColumnMetrics.install(new CountingSink)
      displaced should be theSameInstanceAs sentinel
    finally ColumnMetrics.restore(previous)
  }

  it should "share a pair column when narrowing to one column" in {
    val batch = BatchCodec.intPairs(Array(1, 2), Array(10, 20))
    val values = ColumnBatches.takeColumn(batch, 1)

    values.length shouldBe 2
    values.schema shouldBe Vector(LogicalType.Int32)
    val (view, source) = (values.columns, batch.columns) match
      case (Seq(column), Seq(_, valueColumn)) => (column, valueColumn)
      case other => fail(s"expected a one-column view of the value column, got $other")
    view should be theSameInstanceAs source
    BatchCodec.decodeInts(values) shouldBe Seq(10, 20)
  }

  "nulls" should "roundtrip through the validity bitmap" in {
    val ints = Seq(Some(3), None, Some(0), None)
    val longs = Seq(None, Some(8L))
    val floats = Seq(Some(1.0), None)
    val bools = Seq(None, Some(false), Some(true))
    val pairs = Seq((Some(1), None), (None, Some(2)), (None, None))

    NullableCodec.decodeNullableInts(BatchCodec.nullableInts(ints)) shouldBe ints
    NullableCodec.decodeNullableLongs(BatchCodec.nullableLongs(longs)) shouldBe longs
    NullableCodec.decodeNullableFloat64s(BatchCodec.nullableFloat64s(floats)) shouldBe floats
    NullableCodec.decodeNullableBools(BatchCodec.nullableBools(bools)) shouldBe bools
    NullableCodec.decodeNullableIntPairs(NullableCodec.nullableIntPairs(pairs)) shouldBe pairs
  }

  it should "decode join triples and reject a null without turning it into zero" in {
    val live = 70
    val keys =
      Int32Column.of(Array.tabulate(live + 4)(identity), Validity.allValid(live + 4), live)
    val build = Int32Column(0 until live)
    val probe = Int32Column(0 until live)
    val dense = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32),
      Vector(keys, build, probe),
      live,
    )
    val decoded = BatchCodec.decodeIntTriples(dense)
    decoded.length shouldBe live
    decoded.lift(65).getOrElse(fail("missing row 65")) shouldBe ((65, (65, 65)))

    val nullBuild = Int32Column.of(
      Array.tabulate(live)(identity),
      Validity.pack(live, row => row != 65),
      live,
    )
    val sparse = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32),
      Vector(Int32Column(0 until live), nullBuild, Int32Column(0 until live)),
      live,
    )
    val thrown = intercept[IllegalArgumentException] {
      BatchCodec.decodeIntTriples(sparse)
    }
    thrown.getMessage shouldBe "null join value at row 65"
  }

  it should "decode selected int pairs and ignore a null outside that prefix" in {
    val batch = NullableCodec.nullableIntPairs(
      Seq((Some(1), Some(10)), (None, Some(20)), (Some(3), Some(30))),
    )
    val rows = Array(0, 2, 1)

    BatchCodec.decodeIntPairs(batch, rows, 0) shouldBe Seq.empty[(Int, Int)]
    BatchCodec.decodeIntPairs(batch, rows, 2) shouldBe Seq((1, 10), (3, 30))
    BatchCodec.decodeIntPairs(batch, 1) shouldBe Seq((1, 10))
    val thrown = intercept[ColumnarFallback] {
      BatchCodec.decodeIntPairs(batch, rows, 3)
    }
    thrown.getMessage should include("null Int32 pair at row 1")
    an[ColumnarFallback] should be thrownBy {
      BatchCodec.decodeIntPairs(batch, 2)
    }
  }

  it should "decode selected join rows and ignore a null outside that prefix" in {
    val live = 4
    def column(present: Int => Boolean): Int32Column =
      Int32Column.of(Array.tabulate(live)(identity), Validity.pack(live, present), live)
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32),
      Vector(column(_ => true), column(row => row != 1), column(_ => true)),
      live,
    )
    val rows = Array(0, 2, 1, 3)

    BatchCodec.decodeIntTriples(batch, rows, 2) shouldBe Seq((0, (0, 0)), (2, (2, 2)))
    BatchCodec.decodeIntTriples(batch, 1) shouldBe Seq((0, (0, 0)))
    val thrown = intercept[IllegalArgumentException] {
      BatchCodec.decodeIntTriples(batch, rows, 3)
    }
    thrown.getMessage shouldBe "null join value at row 1"
    an[IllegalArgumentException] should be thrownBy {
      BatchCodec.decodeIntTriples(batch)
    }
  }

  it should "store zero in a null slot and reject a non-null decode" in {
    val column = Int32Column.fromNullable(Seq(Some(4), None))
    column.isValid(0) shouldBe true
    column.isValid(1) shouldBe false
    column.values(1) shouldBe 0

    an[IllegalArgumentException] should be thrownBy {
      BatchCodec.decodeInts(BatchCodec.nullableInts(Seq(Some(4), None)))
    }
  }

  it should "keep presence bits across a 64-row word boundary" in {
    val rows = (0 until 70).map { row =>
      if (row == 63 || row == 64) None else Some(row)
    }

    val decoded = NullableCodec.decodeNullableInts(BatchCodec.nullableInts(rows))

    decoded shouldBe rows
    decoded.slice(62, 66) shouldBe Seq(Some(62), None, None, Some(65))
  }

  "length" should "ignore slots past the live row count" in {
    val values = Array(1, 2, 9, 9)
    val column = Int32Column.of(values, Validity.allValid(values.length), length = 2)
    val batch = new ColumnBatch(Vector(LogicalType.Int32), Vector(column), length = 2)

    column.length shouldBe 2
    values.length shouldBe 4
    BatchCodec.decodeInts(batch) shouldBe Seq(1, 2)
    an[IllegalArgumentException] should be thrownBy column.isValid(2)
  }

  it should "reject a validity bitmap whose capacity differs from the value array" in {
    an[IllegalArgumentException] should be thrownBy {
      Int32Column.of(Array(1, 2, 3), Validity.allValid(1), length = 1)
    }
  }

  "strings" should "collapse duplicates and roundtrip nulls, including code 0" in {
    val rows = Seq(Some("a"), None, Some("a"), Some(""))
    val batch = BatchCodec.nullableStrings(rows)
    val column = utf8(batch)

    NullableCodec.decodeNullableStrings(batch) shouldBe rows
    BatchCodec.decodeStrings(batch) shouldBe rows.map(BatchCodec.stringElement)
    column.dictionary.toSeq shouldBe Seq("a", "")
    column.codes(0) shouldBe 0
    column.isValid(1) shouldBe false
    column.codes(1) shouldBe 0
    column.isValid(3) shouldBe true
    column.codes(3) shouldBe 1
  }

  it should "keep presence bits across a 64-row word boundary" in {
    val rows = (0 until 70).map { row =>
      if (row == 63 || row == 64) None else Some(if (row % 3 == 0) "a" else s"k$row")
    }

    NullableCodec.decodeNullableStrings(BatchCodec.nullableStrings(rows)) shouldBe rows
  }

  it should "write one presence bit per row when encoding nulls directly" in {
    val column = DictUtf8Column.fromIterable(ArraySeq.unsafeWrapArray(texts(5, Set(0, 2))))

    column.length shouldBe 5
    column.isValid(0) shouldBe false
    column.isValid(1) shouldBe true
    column.isValid(2) shouldBe false
    column.isValid(3) shouldBe true
    column.isValid(4) shouldBe true
    column.dictionary.toSeq shouldBe Seq("k1", "k3", "k4")
    column.codes.toSeq shouldBe Seq(0, 0, 0, 1, 2)
  }

  it should "keep every presence bit exact across four words of nulls" in {
    val holes = Set(0, 63, 64, 127, 128, 199)
    val column = DictUtf8Column.fromIterable(ArraySeq.unsafeWrapArray(texts(200, holes)))

    (0 until 200).foreach { row =>
      column.isValid(row) shouldBe !holes.contains(row)
    }
    column.dictionary.length shouldBe 200 - holes.size
  }

  it should "encode empty and all-null inputs without setting any bit" in {
    val empty = DictUtf8Column.fromIterable(Seq.empty)
    empty.length shouldBe 0
    empty.dictionary.length shouldBe 0

    val allNull = DictUtf8Column.fromNullable(Seq(None, None, None))
    allNull.length shouldBe 3
    (0 until 3).foreach { row =>
      allNull.isValid(row) shouldBe false
    }
    allNull.dictionary.length shouldBe 0
    allNull.codes.toSeq shouldBe Seq(0, 0, 0)
  }

  it should "share the dictionary across a slice and rebuild it when batches differ" in {
    val values = (0 until 5).map(row => if (row % 2 == 0) "a" else "b")
    val batch = BatchCodec.strings(values)
    val column = utf8(batch)
    val sliced = ColumnBatches.slice(batch, batchSize = 2)
    val joined = ColumnBatches.concat(sliced)

    sliced.length shouldBe 3
    sliced.foreach { part =>
      utf8(part).dictionary should be theSameInstanceAs column.dictionary
    }
    BatchCodec.decodeStrings(joined) shouldBe values
    utf8(joined).dictionary should be theSameInstanceAs column.dictionary

    val left = BatchCodec.strings(Seq("b", "a"))
    val right = BatchCodec.strings(Seq("a", "c"))
    val merged = ColumnBatches.concat(Vector(left, right))

    BatchCodec.decodeStrings(merged) shouldBe Seq("b", "a", "a", "c")
    utf8(merged).dictionary.toSeq shouldBe Seq("b", "a", "c")

    val copy = BatchCodec.strings(Seq("a", "b"))
    val shared = ColumnBatches.concat(Vector(batch, copy))
    utf8(shared).dictionary should be theSameInstanceAs column.dictionary
    BatchCodec.decodeStrings(shared) shouldBe values ++ Seq("a", "b")
  }

  it should "drop unused dictionary entries when a concat remaps" in {
    val sparse = DictUtf8Column.of(
      Array("a", "b"),
      Array(0, 1),
      Validity.pack(2, row => row == 1),
      length = 2,
    )
    val left = new ColumnBatch(Vector(LogicalType.Utf8Dict), Vector(sparse), sparse.length)
    val right = BatchCodec.strings(Seq("c", "a"))
    val merged = ColumnBatches.concat(Vector(left, right))

    NullableCodec.decodeNullableStrings(merged) shouldBe Seq(None, Some("b"), Some("c"), Some("a"))
    utf8(merged).dictionary.toSeq shouldBe Seq("b", "c", "a")
    utf8(merged).isValid(0) shouldBe false
    utf8(merged).codes(0) shouldBe 0
  }

  it should "keep the head dictionary when every part holds an equal but distinct one" in {
    // Each part encodes its own dictionary, so the parts below hold equal content in distinct
    // instances: the reference check misses and the element-wise check decides the fast path.
    val first = BatchCodec.strings(Seq("a", "b", "a"))
    val second = BatchCodec.strings(Seq("a", "b"))
    val third = BatchCodec.strings(Seq("a", "b", "b"))
    val merged = ColumnBatches.concat(Vector(first, second, third))

    BatchCodec.decodeStrings(merged) shouldBe Seq("a", "b", "a", "a", "b", "a", "b", "b")
    utf8(merged).dictionary.toSeq shouldBe Seq("a", "b")
    utf8(merged).dictionary should be theSameInstanceAs utf8(first).dictionary
    utf8(merged).codes.toSeq shouldBe Seq(0, 1, 0, 0, 1, 0, 1, 1)
  }

  it should "keep null rows and empty strings across a remap" in {
    val leftColumn = DictUtf8Column.of(
      Array("a", ""),
      Array(0, 1, 0),
      Validity.pack(3, row => row != 2),
      length = 3,
    )
    val left = new ColumnBatch(Vector(LogicalType.Utf8Dict), Vector(leftColumn), 3)
    val right = BatchCodec.nullableStrings(Seq(Some("c"), None, Some("a"), Some("")))
    val merged = ColumnBatches.concat(Vector(left, right))

    NullableCodec.decodeNullableStrings(merged) shouldBe
      Seq(Some("a"), Some(""), None, Some("c"), None, Some("a"), Some(""))
    utf8(merged).dictionary.toSeq shouldBe Seq("a", "", "c")
    utf8(merged).isValid(2) shouldBe false
    utf8(merged).isValid(4) shouldBe false
  }

  it should "keep colliding strings distinct when a concat remaps" in {
    "Aa".hashCode() shouldBe "BB".hashCode()
    val leftColumn = DictUtf8Column.of(Array("Aa"), Array(0), Validity.allValid(1), 1)
    val left = new ColumnBatch(Vector(LogicalType.Utf8Dict), Vector(leftColumn), 1)
    val right = BatchCodec.strings(Seq("BB", "Aa", "BB"))
    val merged = ColumnBatches.concat(Vector(left, right))

    BatchCodec.decodeStrings(merged) shouldBe Seq("Aa", "BB", "Aa", "BB")
    utf8(merged).dictionary.toSeq shouldBe Seq("Aa", "BB")
    utf8(merged).codes.toSeq shouldBe Seq(0, 1, 0, 1)
  }

  it should "grow the remap table across several sizes" in {
    val firstKeys = (0 until 5).map(row => s"base$row")
    val rightKeys = (0 until 200).map(row => s"new$row")
    val left = BatchCodec.strings(firstKeys)
    val right = BatchCodec.strings(rightKeys)
    val merged = ColumnBatches.concat(Vector(left, right))

    BatchCodec.decodeStrings(merged) shouldBe firstKeys ++ rightKeys
    utf8(merged).dictionary.toSeq shouldBe firstKeys ++ rightKeys
    utf8(merged).codes.toSeq shouldBe (0 until 205)
  }

  it should "concat exchange-shaped parts with mixed dictionaries and null keys" in {
    // The shape an outer join exchange produces per partition: parts of two source partitions,
    // equal-but-distinct dictionaries beside one differing dictionary, and a null key row.
    val head = BatchCodec.strings(Seq("a", "b", "a"))
    val twin = BatchCodec.strings(Seq("a", "b"))
    val twinWithNull = BatchCodec.nullableStrings(Seq(Some("a"), None, Some("b")))
    val odd = BatchCodec.strings(Seq("c", "a"))
    val merged = ColumnBatches.concat(Vector(head, twin, twinWithNull, odd))

    NullableCodec.decodeNullableStrings(merged) shouldBe Seq(
      Some("a"), Some("b"), Some("a"),
      Some("a"), Some("b"),
      Some("a"), None, Some("b"),
      Some("c"), Some("a"),
    )
    utf8(merged).dictionary.toSeq shouldBe Seq("a", "b", "c")
    utf8(merged).isValid(6) shouldBe false
    utf8(merged).codes.toSeq shouldBe Seq(0, 1, 0, 0, 1, 0, 0, 1, 2, 0)
  }

  it should "ignore slots past the live row count" in {
    val dictionary = Array("a", "z")
    val column = DictUtf8Column.of(dictionary, Array(0, 1, 0), Validity.allValid(3), length = 2)
    val batch = new ColumnBatch(Vector(LogicalType.Utf8Dict), Vector(column), length = 2)

    BatchCodec.decodeStrings(batch) shouldBe Seq("a", "z")
  }

  it should "answer an exchange's repeated dictionary pairs the same way in every part" in {
    // Exchange shape: three source batches whose dictionaries are equal-but-distinct. The
    // concatParts concats meet the same instance pairs once per part, and every part must take
    // the same path a single element-wise check would: the head dictionary instance survives.
    val first = BatchCodec.strings(Seq("a", "b", "a"))
    val second = BatchCodec.strings(Seq("a", "b"))
    val third = BatchCodec.strings(Seq("a", "b", "b"))
    val parts =
      HashExchange.partitionAllUtf8(
        Vector(first, second, third),
        keyOrdinal = 0,
        numPartitions = 4,
        parallelism = 1,
      )

    parts.length shouldBe 4
    parts.map(_.length) shouldBe Seq(0, 4, 4, 0)
    parts.map(BatchCodec.decodeStrings) shouldBe Seq(
      Seq.empty[String],
      Seq("a", "a", "a", "a"),
      Seq("b", "b", "b", "b"),
      Seq.empty[String],
    )
    parts.foreach { part =>
      utf8(part).dictionary should be theSameInstanceAs utf8(first).dictionary
    }
  }

  it should "remap the differing dictionary in every part of the same exchange" in {
    // One differing dictionary beside an equal-but-distinct one: every part's concat compares
    // both pairs, and the parts that hold the differing dictionary's rows remap it exactly once
    // per part, with the same codes the element-wise answer implies.
    val head = BatchCodec.strings(Seq("a", "b"))
    val twin = BatchCodec.strings(Seq("a", "b"))
    val odd = BatchCodec.strings(Seq("c", "a"))
    val parts =
      HashExchange.partitionAllUtf8(
        Vector(head, twin, odd),
        keyOrdinal = 0,
        numPartitions = 4,
        parallelism = 1,
      )

    parts.length shouldBe 4
    parts.map(_.length) shouldBe Seq(0, 3, 2, 1)
    parts.map(BatchCodec.decodeStrings) shouldBe Seq(
      Seq.empty[String],
      Seq("a", "a", "a"),
      Seq("b", "b"),
      Seq("c"),
    )
    parts.map(part => utf8(part).dictionary.toSeq) shouldBe Seq(
      Seq("a", "b"),
      Seq("a"),
      Seq("b"),
      Seq("c"),
    )
  }

  it should "answer a second exchange afresh when the dictionary instances are new" in {
    // Two exchanges in a row: the first holds equal-but-distinct dictionaries, the second holds
    // differing ones, all in fresh instances. A memo kept past one exchange would answer the
    // second from the first's results; each exchange answers only its own pairs.
    val firstRound = HashExchange.partitionAllUtf8(
      Vector(BatchCodec.strings(Seq("a", "b", "a")), BatchCodec.strings(Seq("a", "b"))),
      keyOrdinal = 0,
      numPartitions = 4,
      parallelism = 1,
    )
    firstRound.map(BatchCodec.decodeStrings) shouldBe Seq(
      Seq.empty[String],
      Seq("a", "a", "a"),
      Seq("b", "b"),
      Seq.empty[String],
    )

    val secondRound = HashExchange.partitionAllUtf8(
      Vector(BatchCodec.strings(Seq("x", "y", "x")), BatchCodec.strings(Seq("x", "z"))),
      keyOrdinal = 0,
      numPartitions = 4,
      parallelism = 1,
    )
    secondRound.map(BatchCodec.decodeStrings) shouldBe Seq(
      Seq("x", "x", "x"),
      Seq("y"),
      Seq("z"),
      Seq.empty[String],
    )
  }

  it should "grow the dictionary memo across many distinct pairs in one exchange" in {
    // Forty source batches: 39 distinct dictionary pairs per part across four parts, far more
    // than the memo's initial table, all differing, so every part remaps and the memo must grow
    // without changing a single decoded row.
    val pairs = (0 until 40).map(index => (s"k${index % 3}", s"extra$index"))
    val batches = pairs.map { case (firstKey, secondKey) =>
      BatchCodec.strings(Seq(firstKey, secondKey))
    }.toVector
    val keys = pairs.flatMap { case (firstKey, secondKey) => Seq(firstKey, secondKey) }
    val parts =
      HashExchange.partitionAllUtf8(batches, keyOrdinal = 0, numPartitions = 4, parallelism = 1)

    parts.length shouldBe 4
    val expected = (0 until 4).map { part =>
      keys.filter(key => Math.floorMod(StringHash.hash(key), 4) == part)
    }
    parts.zip(expected).foreach { (part, want) =>
      BatchCodec.decodeStrings(part) shouldBe want
    }
    parts.map(_.length.toLong).sum shouldBe keys.length.toLong
  }

  "zero-row batches" should "return a fresh instance from each schema constructor" in {
    checkFresh(
      () => ColumnBatches.emptyIntLongSum,
      Vector(LogicalType.Int32, LogicalType.Int64),
    )
    checkFresh(
      () => ColumnBatches.emptyIntPairs,
      Vector(LogicalType.Int32, LogicalType.Int32),
    )
    checkFresh(
      () => ColumnBatches.emptyLongPairs,
      Vector(LogicalType.Int64, LogicalType.Int64),
    )
    checkFresh(
      () => ColumnBatches.emptyLongCounts,
      Vector(LogicalType.Int64, LogicalType.Int32),
    )
    checkFresh(
      () => ColumnBatches.emptyStringPairs,
      Vector(LogicalType.Utf8Dict, LogicalType.Int32),
    )
    checkFresh(
      () => ColumnBatches.emptyIntJoin,
      Vector(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32),
    )
    checkFresh(
      () => ColumnBatches.emptyLongJoin,
      Vector(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64),
    )
    checkFresh(
      () => ColumnBatches.emptyStringJoin,
      Vector(LogicalType.Utf8Dict, LogicalType.Int32, LogicalType.Int32),
    )
  }

  "batch construction" should "reject a column that does not match the schema or the row count" in {
    val one = Int32Column(Seq(1))
    val two = Int32Column(Seq(1, 2))

    an[IllegalArgumentException] should be thrownBy {
      new ColumnBatch(Vector(LogicalType.Int64), Vector(one), length = 1)
    }
    an[IllegalArgumentException] should be thrownBy {
      new ColumnBatch(Vector(LogicalType.Int32, LogicalType.Int32), Vector(one, two), length = 1)
    }
  }

  private def checkFresh(build: () => ColumnBatch, schema: Vector[LogicalType]): Unit =
    val left = build()
    val right = build()
    left should not be theSameInstanceAs(right)
    left.length shouldBe 0
    right.length shouldBe 0
    left.schema shouldBe schema
    right.schema shouldBe schema
    left.columns.iterator.zip(right.columns.iterator).zip(schema.iterator).foreach {
      case ((first, second), logicalType) =>
        first should not be theSameInstanceAs(second)
        first.logicalType shouldBe logicalType
        first.length shouldBe 0
        second.length shouldBe 0
        // A zero-length value array is shared and cannot be mutated; only the column wrapper and
        // the validity words are per-instance.
        first.validity.words should not be theSameInstanceAs(second.validity.words)
    }

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def texts(size: Int, holes: Set[Int]): Array[String] =
    val out = new Array[String](size)
    (0 until size).foreach { row =>
      out(row) = if (holes.contains(row)) null else s"k$row"
    }
    out

  private def int32(batch: ColumnBatch): Int32Column = batch.columns match
    case Seq(column: Int32Column) => column
    case other => fail(s"expected an Int32 column, got $other")

  private def int64(batch: ColumnBatch): Int64Column = batch.columns match
    case Seq(column: Int64Column) => column
    case other => fail(s"expected an Int64 column, got $other")

  private def float64(batch: ColumnBatch): Float64Column = batch.columns match
    case Seq(column: Float64Column) => column
    case other => fail(s"expected a Float64 column, got $other")

  private def intPair(batch: ColumnBatch): (Int32Column, Int32Column) = batch.columns match
    case Seq(keys: Int32Column, values: Int32Column) => (keys, values)
    case other => fail(s"expected two Int32 columns, got $other")

  private def longPair(batch: ColumnBatch): (Int64Column, Int64Column) = batch.columns match
    case Seq(keys: Int64Column, values: Int64Column) => (keys, values)
    case other => fail(s"expected two Int64 columns, got $other")
