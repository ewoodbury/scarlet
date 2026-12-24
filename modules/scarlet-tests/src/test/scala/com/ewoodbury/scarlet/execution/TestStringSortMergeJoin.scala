package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{Partition, Plan}

/**
 * String inner sort-merge against the row path. [[KeyedSortMergeJoinSuite]] registers the shared
 * cases; this suite keeps the string key data, the string kernel, the decoders, the batch builder,
 * and the one case only the string kind has.
 */
class TestStringSortMergeJoin extends KeyedSortMergeJoinSuite[String, Int]("string"):

  private val accent = "é"
  private val decomposed = "e\u0301"

  override protected def resetHashSpill(): Unit = StringHashJoinSpill.resetForTest()
  override protected def hashSpillFiles(): Long = StringHashJoinSpill.filesWrittenForTest
  override protected def hashSpillDir(): String = StringHashJoinSpill.lastDirectoryForTest

  override protected def shapePrefix: String = "String"
  override protected def triplesKind: PhysicalOp.Kind = PhysicalOp.Kind.StringTriples

  override protected def emptyPairs(width: Int): Dataset[(String, Int)] =
    presentPairs(width).filterKeys((_: String) => false)
  override protected def presentPairs(width: Int): Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 1, "b" -> 2), width)

  override protected def emptyCaseShapes: Seq[String] =
    Seq(
      "StringSortMergeJoin(Exchange(FilterKey(Scan)), Exchange(Scan))",
      "StringSortMergeJoin(Exchange(Scan), Exchange(FilterKey(Scan)))",
      "StringSortMergeJoin(Exchange(FilterKey(Scan)), Exchange(FilterKey(Scan)))",
    )

  // Left "a" is dictionary code 1. Right "a" is code 0. The match is the decoded string.
  // The last row of each side is a null key and must not match "".
  override protected def assertDuplicateOrder(): Unit =
    val left = batch(
      Array("b", "a", ""),
      Array(0, 1, 2, 1, 0),
      Array(true, true, true, true, false),
      Array(20, 10, 7, 11, 99),
      Array(true, true, true, false, true),
    )
    val right = batch(
      Array("a", "c", ""),
      Array(0, 1, 0, 2, 0),
      Array(true, true, true, true, false),
      Array(100, 30, 0, 8, 5),
      Array(true, true, false, true, true),
    )
    val joined = StringSortMerge.inner(left, right)
    shown(BatchCodec.decodeStringJoinKeepingNulls(joined, joined.length)) shouldBe Seq(
      ",7,8",
      "a,10,100",
      "a,10,null",
      "a,null,100",
      "a,null,null",
    )

  override protected def nullKeyLeft(width: Int): Dataset[(String, Int)] =
    pairs(
      Seq(
        erased("a", intRef(10)),
        erased(absentKey, intRef(99)),
        erased("", intRef(7)),
        erased("d", intRef(40)),
      ),
      width,
    )
  override protected def nullKeyRight(width: Int): Dataset[(String, Int)] =
    pairs(
      Seq(
        erased("a", intRef(100)),
        erased(absentKey, intRef(7)),
        erased("", intRef(8)),
        erased("d", absent),
      ),
      width,
    )
  override protected def nullKeyExpected: Iterable[Product] =
    Seq(
      pair("", pair(intRef(7), intRef(8))),
      pair("a", pair(intRef(10), intRef(100))),
      pair("d", pair(intRef(40), absent)),
    )

  override protected def tenTimesLeft(width: Int): Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq.tabulate(10)(index => "k" -> index) :+ ("z" -> 90), width)
  override protected def tenTimesRight(width: Int): Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("k" -> 100, "k" -> 101, "m" -> 80), width)
  override protected def tenTimesExpected: Iterable[Product] =
    for
      leftValue <- 0 until 10
      rightValue <- Seq(100, 101)
    yield "k" -> ((leftValue, rightValue))

  it should "match an empty string and keep an accent distinct from its decomposition" in {
    accent should not be decomposed
    Seq(1, 4).foreach { width =>
      val left = DatasetPlans.fromIterable(Seq("" -> 1, accent -> 2, decomposed -> 3), width)
      val right = DatasetPlans.fromIterable(Seq("" -> 10, decomposed -> 20, accent -> 30), width)
      val expected = Seq(
        "" -> ((1, 10)),
        accent -> ((2, 30)),
        decomposed -> ((3, 20)),
      )
      agree(left.sortMergeJoin(right), expected, width, shape)
    }
  }

  override protected def lowerLeft: Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 1, "b" -> 2), 4)
  override protected def lowerRight: Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 10, "c" -> 3), 4)

  override protected def agreeValues(columnar: List[Row], expected: Iterable[Product]): Unit =
    shown(columnar) should contain theSameElementsAs shown(expected)

  override protected def assertDigestsAgree(columnar: List[Row], rowRows: List[Row]): Unit =
    val left = JoinDigest.fromString(columnar)
    val right = JoinDigest.fromString(rowRows)
    withClue(JoinDigest.difference(left, right)) {
      JoinDigest.agrees(left, right) shouldBe true
    }

  override protected def tripleBatches(plan: Plan[?]): Vector[ColumnBatch] =
    val lowered =
      PhysicalPlanner.lower(plan).getOrElse(fail(s"expected a lowered plan, got $plan"))
    RunColumns.interpret(lowered) match
      case Executor.Columns.StringTriples(parts) => parts
      case other => fail(s"expected string triples, got $other")

  private def batch(
      dictionary: Array[String],
      codes: Array[Int],
      keyPresent: Array[Boolean],
      values: Array[Int],
      valuePresent: Array[Boolean],
  ): ColumnBatch =
    val width = codes.length
    val keyColumn = DictUtf8Column.of(
      dictionary,
      codes,
      Validity.pack(width, row => keyPresent(row)),
      width,
    )
    val valueColumn =
      Int32Column.of(values, Validity.pack(width, row => valuePresent(row)), width)
    new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int32),
      Vector(keyColumn, valueColumn),
      width,
    )

  private def pairs(
      rows: Seq[(String, Int)],
      width: Int,
  ): Dataset[(String, Int)] =
    val bySlot = rows.zipWithIndex.groupBy((_, index) => index % width)
    val partitions = (0 until width).map { slot =>
      val entries = bySlot.getOrElse(slot, Seq.empty[((String, Int), Int)]).map { (entry, _) =>
        entry
      }
      Partition(entries)
    }
    DatasetPlans(Plan.Source(partitions))

  private def pair[A, B](key: A, value: B): (A, B) =
    (key, value)

  /**
   * A `(String, Int)` cell. The cast is on the tuple, so a null `Integer` is not unboxed to `0`.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  private def erased(key: String, value: Integer): (String, Int) =
    Tuple2[String, Integer](key, value).asInstanceOf[(String, Int)]

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def absent: Integer = null

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def absentKey: String = null

  private def intRef(value: Int): Integer = Integer.valueOf(value)

  /**
   * Named erasure boundary. A join row may hold a null int. `productElement` reads it without
   * unboxing. Tuple `==` unboxes a null int.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def shown(rows: Iterable[Product]): Seq[String] =
    rows.toSeq.map { entry =>
      val values = entry.productElement(1).asInstanceOf[Product]
      Seq(entry.productElement(0), values.productElement(0), values.productElement(1))
        .map {
          case null => "null"
          case value: Int => String.valueOf(value)
          case value: String => value
          case _ => "other"
        }
        .mkString(",")
    }
