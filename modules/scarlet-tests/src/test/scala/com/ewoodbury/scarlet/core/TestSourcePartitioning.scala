package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.support.Check

class TestSourcePartitioning extends AnyFlatSpec with Matchers {

  private def partitionSizes[A](dc: Dataset[A]): Seq[Int] = dc.plan match {
    case Plan.Source(partitions, _) => partitions.map(partition => partition.data.size)
    case other => fail(s"Expected Plan.Source, got $other")
  }

  "Dataset.apply" should "produce exactly the requested number of balanced partitions" in {
    val dc = DatasetPlans.fromIterable(Seq(1, 2, 3, 4, 5), 3)

    partitionSizes(dc) shouldEqual Seq(2, 2, 1)
    sourceDescriptor(dc) shouldEqual Plan.SourceDescriptor.Unknown
  }

  it should "produce exactly N empty partitions for empty input" in {
    val dc = DatasetPlans.fromIterable(Seq.empty[Int], 3)

    partitionSizes(dc) shouldEqual Seq(0, 0, 0)
  }

  it should "produce N partitions when records are fewer than partitions" in {
    val dc = DatasetPlans.fromIterable(Seq(1, 2), 4)

    partitionSizes(dc) shouldEqual Seq(1, 1, 0, 0)
  }

  it should "distribute evenly divisible input into equal partitions" in {
    val dc = DatasetPlans.fromIterable(Seq(1, 2, 3, 4), 2)

    partitionSizes(dc) shouldEqual Seq(2, 2)
  }

  it should "preserve input order within partitions and across partitions" in {
    val data = (1 to 100)
    val dc = DatasetPlans.fromIterable(data, 7)

    dc.collect() shouldEqual data
  }

  it should "place earlier records in earlier partitions" in {
    val dc = DatasetPlans.fromIterable(Seq(1, 2, 3, 4, 5), 2)

    dc.plan match {
      case Plan.Source(partitions, _) =>
        Check.first(partitions).data.toSeq shouldEqual Seq(1, 2, 3)
        Check.first(partitions.drop(1)).data.toSeq shouldEqual Seq(4, 5)
      case other => fail(s"Expected Plan.Source, got $other")
    }
  }

  it should "reject non-positive partition counts before reading the source" in {
    val read = new java.util.concurrent.atomic.AtomicBoolean(false)
    val data = new Iterable[Int]:
      def iterator: Iterator[Int] = new Iterator[Int]:
        def hasNext: Boolean = true
        def next(): Int =
          if (read.compareAndSet(false, true)) then 1
          else throw new IllegalStateException("source iterator was read past the first element")

    an[IllegalArgumentException] should be thrownBy DatasetPlans.fromIterable(Seq(1, 2), 0)
    an[IllegalArgumentException] should be thrownBy DatasetPlans.fromIterable(data, 0)
    an[IllegalArgumentException] should be thrownBy DatasetPlans.fromIterable(data, -2)
    read.get() shouldBe false
  }

  it should "support execution over empty partitions end to end" in {
    val dc = DatasetPlans.fromIterable(Seq.empty[(String, Int)], 3)

    dc.collect() shouldEqual Seq.empty[(String, Int)]
    dc.count() shouldEqual 0L
    dc.map(pair => pair._2).collect() shouldEqual Seq.empty[Int]
    dc.filter(pair => pair._2 > 0).collect() shouldEqual Seq.empty[(String, Int)]
    dc.groupByKey.collect() shouldEqual Seq.empty[(String, Iterable[Int])]
  }

  it should "support a single element in many partitions" in {
    val dc = DatasetPlans.fromIterable(Seq(42), 4)

    partitionSizes(dc) shouldEqual Seq(1, 0, 0, 0)
    dc.collect() shouldEqual Seq(42)
  }

  it should "leave a string iterable on the unknown descriptor" in {
    val present = DatasetPlans.fromIterable(Seq("a", "b"), 2)
    sourceDescriptor(present) shouldEqual Plan.SourceDescriptor.Unknown
    present.collect() shouldEqual Seq("a", "b")

    val empty = DatasetPlans.fromIterable(Seq.empty[String], 2)
    sourceDescriptor(empty) shouldEqual Plan.SourceDescriptor.Unknown
    partitionSizes(empty) shouldEqual Seq(0, 0)
    empty.collect() shouldEqual Seq.empty[String]
    empty.count() shouldEqual 0L
  }

  "Dataset.ofInts" should "copy contiguous ranges into primitive partitions" in {
    val input = Array(1, 2, 3, 4, 5)
    val dc = DatasetPlans.ofInts(input, 3)
    input(0) = 99

    partitionSizes(dc) shouldEqual Seq(2, 2, 1)
    sourceDescriptor(dc) shouldEqual Plan.SourceDescriptor.Ints
    dc.collect() shouldEqual Seq(1, 2, 3, 4, 5)
    sourceData(dc).foreach {
      case stored: IntArrays =>
        stored.values should not be theSameInstanceAs(input)
      case other => fail(s"expected IntArrays, got $other")
    }
  }

  it should "produce exactly N empty primitive partitions" in {
    val dc = DatasetPlans.ofInts(Array.empty[Int], 3)

    partitionSizes(dc) shouldEqual Seq(0, 0, 0)
    dc.collect() shouldEqual Seq.empty[Int]
    dc.sum shouldEqual 0L
    sourceData(dc).foreach {
      case stored: IntArrays => stored.knownSize shouldEqual 0
      case other => fail(s"expected IntArrays, got $other")
    }
  }

  it should "reject a non-positive partition count" in {
    val caught = intercept[IllegalArgumentException] {
      DatasetPlans.ofInts(Array(1), 0)
    }
    caught.getMessage shouldBe partitionCountMessage
    an[IllegalArgumentException] should be thrownBy DatasetPlans.ofInts(Array(1), -2)
  }

  "Dataset.ofDoubles" should "copy contiguous ranges into primitive partitions" in {
    val input = Array(1.5, -2.0, 3.25)
    val dc = DatasetPlans.ofDoubles(input, 2)
    input(0) = 9.0

    partitionSizes(dc) shouldEqual Seq(2, 1)
    sourceDescriptor(dc) shouldEqual Plan.SourceDescriptor.Doubles
    dc.collect() shouldEqual Seq(1.5, -2.0, 3.25)
    sourceData(dc).foreach {
      case stored: DoubleArrays =>
        stored.values should not be theSameInstanceAs(input)
      case other => fail(s"expected DoubleArrays, got $other")
    }
  }

  it should "produce exactly N empty primitive partitions" in {
    val dc = DatasetPlans.ofDoubles(Array.empty[Double], 4)

    partitionSizes(dc) shouldEqual Seq(0, 0, 0, 0)
    dc.collect() shouldEqual Seq.empty[Double]
    dc.sum shouldEqual 0.0
    sourceData(dc).foreach {
      case stored: DoubleArrays => stored.knownSize shouldEqual 0
      case other => fail(s"expected DoubleArrays, got $other")
    }
  }

  it should "reject a non-positive partition count" in {
    val caught = intercept[IllegalArgumentException] {
      DatasetPlans.ofDoubles(Array(1.0), 0)
    }
    caught.getMessage shouldBe partitionCountMessage
    an[IllegalArgumentException] should be thrownBy DatasetPlans.ofDoubles(Array(1.0), -1)
  }

  "IntArrays" should "iterate copied ints, including an empty array" in {
    val raw = Array(1, 2)
    val owned = IntArrays(raw)
    raw(0) = 9

    owned.toList shouldEqual List(1, 2)
    owned.knownSize shouldEqual 2
    owned.values should not be theSameInstanceAs(raw)
    IntArrays(Array.empty[Int]).toList shouldEqual Nil
    IntArrays(Array.empty[Int]).knownSize shouldEqual 0
  }

  "Dataset.ofLongs" should "copy contiguous ranges into primitive partitions" in {
    val input = Array(1L, 2L, 3L, 4L, 5L)
    val dc = DatasetPlans.ofLongs(input, 3)
    input(0) = 99L

    partitionSizes(dc) shouldEqual Seq(2, 2, 1)
    sourceDescriptor(dc) shouldEqual Plan.SourceDescriptor.Longs
    dc.collect() shouldEqual Seq(1L, 2L, 3L, 4L, 5L)
    dc.sum shouldEqual 15L
    sourceData(dc).foreach {
      case stored: LongArrays =>
        stored.values should not be theSameInstanceAs(input)
      case other => fail(s"expected LongArrays, got $other")
    }
  }

  it should "produce exactly N empty primitive partitions" in {
    val dc = DatasetPlans.ofLongs(Array.empty[Long], 3)

    partitionSizes(dc) shouldEqual Seq(0, 0, 0)
    dc.collect() shouldEqual Seq.empty[Long]
    dc.sum shouldEqual 0L
    sourceData(dc).foreach {
      case stored: LongArrays => stored.knownSize shouldEqual 0
      case other => fail(s"expected LongArrays, got $other")
    }
  }

  it should "reject a non-positive partition count" in {
    val caught = intercept[IllegalArgumentException] {
      DatasetPlans.ofLongs(Array(1L), 0)
    }
    caught.getMessage shouldBe partitionCountMessage
    an[IllegalArgumentException] should be thrownBy DatasetPlans.ofLongs(Array(1L), -2)
  }

  "Dataset.ofBools" should "copy contiguous ranges into primitive partitions" in {
    val input = Array(true, false, true, false, true)
    val dc = DatasetPlans.ofBools(input, 3)
    input(0) = false

    partitionSizes(dc) shouldEqual Seq(2, 2, 1)
    sourceDescriptor(dc) shouldEqual Plan.SourceDescriptor.Bools
    dc.collect() shouldEqual Seq(true, false, true, false, true)
    dc.count() shouldEqual 5L
    sourceData(dc).foreach {
      case stored: BoolArrays =>
        stored.values should not be theSameInstanceAs(input)
      case other => fail(s"expected BoolArrays, got $other")
    }
  }

  it should "produce exactly N empty primitive partitions" in {
    val dc = DatasetPlans.ofBools(Array.empty[Boolean], 3)

    partitionSizes(dc) shouldEqual Seq(0, 0, 0)
    dc.collect() shouldEqual Seq.empty[Boolean]
    dc.count() shouldEqual 0L
    sourceData(dc).foreach {
      case stored: BoolArrays => stored.knownSize shouldEqual 0
      case other => fail(s"expected BoolArrays, got $other")
    }
  }

  it should "reject a non-positive partition count" in {
    val caught = intercept[IllegalArgumentException] {
      DatasetPlans.ofBools(Array(true), 0)
    }
    caught.getMessage shouldBe partitionCountMessage
    an[IllegalArgumentException] should be thrownBy DatasetPlans.ofBools(Array(true), -2)
  }

  "BoolArrays" should "iterate copied booleans, including an empty array" in {
    val raw = Array(true, false)
    val owned = BoolArrays(raw)
    raw(0) = false

    owned.toList shouldEqual List(true, false)
    owned.knownSize shouldEqual 2
    owned.values should not be theSameInstanceAs(raw)
    BoolArrays(Array.empty[Boolean]).toList shouldEqual Nil
    BoolArrays(Array.empty[Boolean]).knownSize shouldEqual 0
  }

  "Dataset.ofStrings" should "copy contiguous ranges into string partitions" in {
    val input = Array("a", "bb", "a", "c", "d")
    val dc = DatasetPlans.ofStrings(input, 3)
    input(0) = "z"

    partitionSizes(dc) shouldEqual Seq(2, 2, 1)
    sourceDescriptor(dc) shouldEqual Plan.SourceDescriptor.Strings
    dc.collect() shouldEqual Seq("a", "bb", "a", "c", "d")
    dc.count() shouldEqual 5L
    sourceData(dc).foreach {
      case stored: StringArrays =>
        stored.values should not be theSameInstanceAs(input)
      case other => fail(s"expected StringArrays, got $other")
    }
  }

  it should "produce exactly N empty string partitions" in {
    val dc = DatasetPlans.ofStrings(Array.empty[String], 3)

    partitionSizes(dc) shouldEqual Seq(0, 0, 0)
    sourceDescriptor(dc) shouldEqual Plan.SourceDescriptor.Strings
    dc.collect() shouldEqual Seq.empty[String]
    dc.count() shouldEqual 0L
    sourceData(dc).foreach {
      case stored: StringArrays => stored.knownSize shouldEqual 0
      case other => fail(s"expected StringArrays, got $other")
    }
  }

  it should "reject a non-positive partition count" in {
    val caught = intercept[IllegalArgumentException] {
      DatasetPlans.ofStrings(Array("a"), 0)
    }
    caught.getMessage shouldBe partitionCountMessage
    an[IllegalArgumentException] should be thrownBy DatasetPlans.ofStrings(Array("a"), -2)
  }

  "StringArrays" should "iterate copied strings, including an empty array" in {
    val raw = Array("a", "b")
    val owned = StringArrays(raw)
    raw(0) = "z"

    owned.toList shouldEqual List("a", "b")
    owned.knownSize shouldEqual 2
    owned.values should not be theSameInstanceAs(raw)
    StringArrays(Array.empty[String]).toList shouldEqual Nil
    StringArrays(Array.empty[String]).knownSize shouldEqual 0
  }

  "LongArrays" should "iterate copied longs, including an empty array" in {
    val raw = Array(1L, 2L)
    val owned = LongArrays(raw)
    raw(0) = 9L

    owned.toList shouldEqual List(1L, 2L)
    owned.knownSize shouldEqual 2
    owned.values should not be theSameInstanceAs(raw)
    LongArrays(Array.empty[Long]).toList shouldEqual Nil
    LongArrays(Array.empty[Long]).knownSize shouldEqual 0
  }

  "DoubleArrays" should "iterate copied doubles, including an empty array" in {
    val raw = Array(1.5, -2.0)
    val owned = DoubleArrays(raw)
    raw(0) = 9.0

    owned.toList shouldEqual List(1.5, -2.0)
    owned.knownSize shouldEqual 2
    owned.values should not be theSameInstanceAs(raw)
    DoubleArrays(Array.empty[Double]).toList shouldEqual Nil
    DoubleArrays(Array.empty[Double]).knownSize shouldEqual 0
  }

  "IntPairArrays" should "iterate pairs in order and copy its arrays" in {
    val keys = Array(1, 2)
    val values = Array(10, 20)
    val pairs = IntPairArrays(keys, values)
    keys(0) = 9
    values(1) = 9

    pairs.toList shouldEqual List((1, 10), (2, 20))
    pairs.knownSize shouldEqual 2
    pairs.keys should not be theSameInstanceAs(keys)
    pairs.values should not be theSameInstanceAs(values)
    IntPairArrays(Array.empty[Int], Array.empty[Int]).toList shouldEqual Nil
    val caught = intercept[IllegalArgumentException] {
      IntPairArrays(Array(1), Array.empty[Int])
    }
    caught.getMessage shouldBe lengthMismatchMessage
    val owned = intercept[IllegalArgumentException] {
      IntPairArrays.fromOwned(Array(1), Array(10, 20))
    }
    owned.getMessage shouldBe lengthMismatchMessage
  }

  "Dataset.ofIntPairs" should "copy key and value ranges and still iterate" in {
    val keys = Array(1, 2, 1, 3, 2)
    val values = Array(10, 20, 5, 7, 1)
    val dc = DatasetPlans.ofIntPairs(keys, values, 2)
    keys(0) = 0
    values(4) = 0

    partitionSizes(dc) shouldEqual Seq(3, 2)
    sourceDescriptor(dc) shouldEqual Plan.SourceDescriptor.Pairs
    dc.collect() shouldEqual Seq((1, 10), (2, 20), (1, 5), (3, 7), (2, 1))
    sourceData(dc).foreach {
      case stored: IntPairArrays =>
        stored.keys should not be theSameInstanceAs(keys)
        stored.values should not be theSameInstanceAs(values)
      case other => fail(s"expected IntPairArrays, got $other")
    }
  }

  it should "produce exactly N empty pair partitions" in {
    val dc = DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 3)

    partitionSizes(dc) shouldEqual Seq(0, 0, 0)
    dc.collect() shouldEqual Seq.empty[(Int, Int)]
    dc.count() shouldEqual 0L
    sourceData(dc).foreach {
      case stored: IntPairArrays => stored.knownSize shouldEqual 0
      case other => fail(s"expected IntPairArrays, got $other")
    }
  }

  it should "reject unequal key and value arrays" in {
    val caught = intercept[IllegalArgumentException] {
      DatasetPlans.ofIntPairs(Array(1, 2), Array(1), 1)
    }
    caught.getMessage shouldBe lengthMismatchMessage
  }

  it should "reject a longer value array before slicing hides it" in {
    val caught = intercept[IllegalArgumentException] {
      DatasetPlans.ofIntPairs(Array(1), Array(1, 2), 1)
    }
    caught.getMessage shouldBe lengthMismatchMessage
  }

  it should "reject a non-positive partition count" in {
    val caught = intercept[IllegalArgumentException] {
      DatasetPlans.ofIntPairs(Array(1), Array(2), 0)
    }
    caught.getMessage shouldBe partitionCountMessage
    an[IllegalArgumentException] should be thrownBy {
      DatasetPlans.ofIntPairs(Array(1), Array(2), -3)
    }
  }

  "LongPairArrays" should "iterate pairs in order and copy its arrays" in {
    val keys = Array(1L, 2L)
    val values = Array(10L, 20L)
    val pairs = LongPairArrays(keys, values)
    keys(0) = 9L
    values(1) = 9L

    pairs.toList shouldEqual List((1L, 10L), (2L, 20L))
    pairs.knownSize shouldEqual 2
    pairs.keys should not be theSameInstanceAs(keys)
    pairs.values should not be theSameInstanceAs(values)
    LongPairArrays(Array.empty[Long], Array.empty[Long]).toList shouldEqual Nil
    val caught = intercept[IllegalArgumentException] {
      LongPairArrays(Array(1L), Array.empty[Long])
    }
    caught.getMessage shouldBe longLengthMismatchMessage
    val owned = intercept[IllegalArgumentException] {
      LongPairArrays.fromOwned(Array(1L), Array(10L, 20L))
    }
    owned.getMessage shouldBe longLengthMismatchMessage
  }

  "Dataset.ofLongPairs" should "copy key and value ranges and still iterate" in {
    val keys = Array(1L, 2L, 1L, 3L, 2L)
    val values = Array(10L, 20L, 5L, 7L, 1L)
    val dc = DatasetPlans.ofLongPairs(keys, values, 2)
    keys(0) = 0L
    values(4) = 0L

    partitionSizes(dc) shouldEqual Seq(3, 2)
    sourceDescriptor(dc) shouldEqual Plan.SourceDescriptor.LongPairs
    dc.collect() shouldEqual Seq((1L, 10L), (2L, 20L), (1L, 5L), (3L, 7L), (2L, 1L))
    sourceData(dc).foreach {
      case stored: LongPairArrays =>
        stored.keys should not be theSameInstanceAs(keys)
        stored.values should not be theSameInstanceAs(values)
      case other => fail(s"expected LongPairArrays, got $other")
    }
  }

  it should "produce exactly N empty long-pair partitions" in {
    val dc = DatasetPlans.ofLongPairs(Array.empty[Long], Array.empty[Long], 3)

    partitionSizes(dc) shouldEqual Seq(0, 0, 0)
    dc.collect() shouldEqual Seq.empty[(Long, Long)]
    dc.count() shouldEqual 0L
    sourceData(dc).foreach {
      case stored: LongPairArrays => stored.knownSize shouldEqual 0
      case other => fail(s"expected LongPairArrays, got $other")
    }
  }

  it should "reject unequal long key and value arrays" in {
    val caught = intercept[IllegalArgumentException] {
      DatasetPlans.ofLongPairs(Array(1L, 2L), Array(1L), 1)
    }
    caught.getMessage shouldBe longLengthMismatchMessage
  }

  it should "reject a longer long value array before slicing hides it" in {
    val caught = intercept[IllegalArgumentException] {
      DatasetPlans.ofLongPairs(Array(1L), Array(1L, 2L), 1)
    }
    caught.getMessage shouldBe longLengthMismatchMessage
  }

  it should "reject a non-positive long-pair partition count" in {
    val caught = intercept[IllegalArgumentException] {
      DatasetPlans.ofLongPairs(Array(1L), Array(2L), 0)
    }
    caught.getMessage shouldBe partitionCountMessage
    an[IllegalArgumentException] should be thrownBy {
      DatasetPlans.ofLongPairs(Array(1L), Array(2L), -3)
    }
  }

  private val partitionCountMessage = "requirement failed: Number of partitions must be positive."

  private val lengthMismatchMessage =
    s"requirement failed: ${IntPairArrays.LengthMismatch}"

  private val longLengthMismatchMessage =
    s"requirement failed: ${LongPairArrays.LengthMismatch}"

  private def sourceData[A](dc: Dataset[A]): Seq[Iterable[A]] = dc.plan match {
    case Plan.Source(partitions, _) => partitions.map(_.data)
    case other => fail(s"Expected Plan.Source, got $other")
  }

  private def sourceDescriptor[A](dc: Dataset[A]): Plan.SourceDescriptor = dc.plan match {
    case Plan.Source(_, descriptor) => descriptor
    case other => fail(s"Expected Plan.Source, got $other")
  }
}
