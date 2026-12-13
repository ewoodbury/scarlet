package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.Plan

/**
 * Long inner sort-merge against the row path. [[KeyedSortMergeJoinSuite]] registers the shared
 * cases; this suite keeps the long key data, the long kernel, the decoders, and the batch builder.
 */
class TestLongSortMergeJoin extends KeyedSortMergeJoinSuite[Long, Long]("long"):

  override protected def resetHashSpill(): Unit = LongHashJoinSpill.resetForTest()
  override protected def hashSpillFiles(): Long = LongHashJoinSpill.filesWrittenForTest
  override protected def hashSpillDir(): String = LongHashJoinSpill.lastDirectoryForTest

  override protected def shapePrefix: String = "Long"
  override protected def triplesKind: PhysicalOp.Kind = PhysicalOp.Kind.LongTriples

  override protected def emptyPairs(width: Int): DistCollection[(Long, Long)] =
    DistCollection.ofLongPairs(Array.empty[Long], Array.empty[Long], width)
  override protected def presentPairs(width: Int): DistCollection[(Long, Long)] =
    DistCollection.ofLongPairs(Array(1L, -4L, Long.MinValue), Array(2L, 5L, 7L), width)
  override protected def emptyCaseShapes: Seq[String] = Seq(shape, shape, shape)

  // The last left row is a null key whose payload is 0. It must not match key 0.
  // Stable sort, then each left row of a group with every right row of that group.
  // Key 0, then the two left 1s against (100, null). Key 2 has no partner.
  override protected def assertDuplicateOrder(): Unit =
    val left = batch(
      Array(2L, 1L, 0L, 1L, 0L),
      Array(true, true, true, true, false),
      Array(20L, 10L, 7L, 11L, 99L),
      Array(true, true, true, false, true),
    )
    val right = batch(
      Array(1L, 3L, 1L, 0L, 0L),
      Array(true, true, true, true, false),
      Array(100L, 30L, 0L, 8L, 5L),
      Array(true, true, false, true, true),
    )
    val joined = LongSortMerge.inner(left, right)
    BatchCodec.decodeLongTriplesPreservingAbsence(joined) shouldBe Seq(
      (0L, pair(longRef(7L), longRef(8L))),
      (1L, pair(longRef(10L), longRef(100L))),
      (1L, pair(longRef(10L), absent)),
      (1L, pair(absent, longRef(100L))),
      (1L, pair(absent, absent)),
    )

  override protected def nullKeyLeft(width: Int): DistCollection[(Long, Long)] =
    DistCollection(
      Seq(
        pair(longRef(1L), longRef(10L)),
        pair(absent, longRef(99L)),
        pair(longRef(0L), longRef(7L)),
        pair(longRef(4L), longRef(40L)),
      ),
      width,
    )
  override protected def nullKeyRight(width: Int): DistCollection[(Long, Long)] =
    DistCollection(
      Seq(
        pair(longRef(1L), longRef(100L)),
        pair(absent, longRef(7L)),
        pair(longRef(0L), longRef(8L)),
        pair(longRef(4L), absent),
      ),
      width,
    )
  override protected def nullKeyExpected: Iterable[Product] =
    Seq(
      (0L, (7L, 8L)),
      (1L, (10L, 100L)),
      (4L, pair(longRef(40L), absent)),
    )

  override protected def tenTimesLeft(width: Int): DistCollection[(Long, Long)] =
    val leftKeys = Array.tabulate(10)(_ => 5L) :+ 9L
    val leftValues = Array.tabulate(10)(_.toLong) :+ 90L
    DistCollection.ofLongPairs(leftKeys, leftValues, width)
  override protected def tenTimesRight(width: Int): DistCollection[(Long, Long)] =
    DistCollection.ofLongPairs(Array(5L, 5L, 8L), Array(100L, 101L, 80L), width)
  override protected def tenTimesExpected: Iterable[Product] =
    for
      leftValue <- 0L until 10L
      rightValue <- Seq(100L, 101L)
    yield (5L, (leftValue, rightValue))

  override protected def lowerLeft: DistCollection[(Long, Long)] =
    DistCollection.ofLongPairs(Array(1L, 2L), Array(10L, 20L), 4)
  override protected def lowerRight: DistCollection[(Long, Long)] =
    DistCollection.ofLongPairs(Array(1L, 3L), Array(100L, 30L), 4)

  override protected def agreeValues(columnar: List[Row], expected: Iterable[Product]): Unit =
    columnar should contain theSameElementsAs expected

  override protected def assertDigestsAgree(columnar: List[Row], rowRows: List[Row]): Unit =
    val left = JoinDigest.fromLong(columnar)
    val right = JoinDigest.fromLong(rowRows)
    withClue(JoinDigest.difference(left, right)) {
      JoinDigest.agrees(left, right) shouldBe true
    }

  override protected def tripleBatches(plan: Plan[_]): Vector[ColumnBatch] =
    val lowered =
      ColumnarPlanner.lower(plan).getOrElse(fail(s"expected a lowered plan, got $plan"))
    ColumnarInterpreter.interpret(plan, lowered) match
      case ColumnarInterpreter.Columns.LongTriples(parts) => parts
      case other => fail(s"expected long triples, got $other")

  private def batch(
      keys: Array[Long],
      keyPresent: Array[Boolean],
      values: Array[Long],
      valuePresent: Array[Boolean],
  ): ColumnBatch =
    val keyColumn =
      Int64Column.of(keys, Validity.pack(keys.length, row => keyPresent(row)), keys.length)
    val valueColumn =
      Int64Column.of(values, Validity.pack(values.length, row => valuePresent(row)), values.length)
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(keyColumn, valueColumn),
      keys.length,
    )

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  private def pair(key: java.lang.Long, value: java.lang.Long): (Long, Long) =
    Tuple2(key, value).asInstanceOf[(Long, Long)]

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def absent: java.lang.Long = null

  private def longRef(value: Long): java.lang.Long = java.lang.Long.valueOf(value)
