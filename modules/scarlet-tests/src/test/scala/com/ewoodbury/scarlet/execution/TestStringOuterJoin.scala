package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{Partition, Plan, TypedJoin}
import com.ewoodbury.scarlet.execution.BatchColumns.int32
import com.ewoodbury.scarlet.execution.SuiteFixtures.*

/**
 * String outer joins. [[KeyedOuterJoinSuite]] registers the shared cases; this suite keeps the
 * string key data, the string kernels, decoders, and batch builders, and the one case only the
 * string kind has. A null value stays on the row path. A missing partner is an absence bit. A null
 * key is a clear validity bit and is not a dictionary lookup.
 */
class TestStringOuterJoin extends KeyedOuterJoinSuite[String, Int]("string"):

  private val accent = "é"
  private val decomposed = "e\u0301"

  override protected def resetHashSpill(): Unit = StringHashJoinSpill.resetForTest()

  override protected def outerKind: PhysicalOp.Kind = PhysicalOp.Kind.StringOuter
  override protected def triplesKind: PhysicalOp.Kind = PhysicalOp.Kind.StringTriples
  override protected def shapePrefix: String = "String"

  override protected def keyValid(batch: ColumnBatch, row: Int): Boolean =
    utf8(batch).isValid(row)

  override protected def keyHashAt(batch: ColumnBatch, row: Int): Int =
    val keys = utf8(batch)
    StringHash.hash(keys.dictionary(keys.codes(row)))

  override protected def checkKeyRow(side: String, batch: ColumnBatch, row: Int): Unit =
    val keys = utf8(batch)
    if (!keys.isValid(row)) then absentValue(side, int32(batch, 1), int32(batch, 2), row)

  override protected def hashSpillFiles(): Long = StringHashJoinSpill.filesWrittenForTest
  override protected def hashSpillDir(): String = StringHashJoinSpill.lastDirectoryForTest

  override protected def kernelHashLeftOuter(clear: ColumnBatch, present: ColumnBatch): Unit =
    val _ = StringOuterPipeline.hashLeftOuterJoin(
      Vector(clear),
      Vector(present),
      numPartitions = 2,
      parallelism = 1,
      batchSize = 4,
      buildBudgetBytes = 1024L * 1024L,
    )

  override protected def kernelBroadcastLeftOuter(
      probes: Vector[ColumnBatch],
      build: ColumnBatch,
      buildBudgetBytes: Long,
  ): Vector[ColumnBatch] =
    StringOuterPipeline.broadcastLeftOuterJoin(
      probes,
      Vector(build),
      parallelism = 1,
      buildBudgetBytes = buildBudgetBytes,
    )

  override protected def kernelSortMergeLeftOuter(clear: ColumnBatch, present: ColumnBatch): Unit =
    val _ = StringSortMerge.leftOuter(clear, present)

  override protected def kernelClear: ColumnBatch = stringPair("a", 0, valuePresent = false)
  override protected def kernelPresent: ColumnBatch = stringPair("a", 10, valuePresent = true)
  override protected def kernelEmptyBatch: ColumnBatch =
    stringPairBatch(Array.empty[String], Array.empty[Int], valuePresent = true)

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  override protected def decodeRows(batch: ColumnBatch, absent: AbsentSide): Seq[Any] =
    StringOuterDecode.decode(batch, absent)

  override protected def assertBudgetMessages(
      thrown: IllegalStateException,
      hashedThrow: IllegalStateException,
  ): Unit =
    thrown.getMessage should include("string shuffle-hash build piece retains about")
    thrown.getMessage should include("above the budget of 1 bytes")
    (thrown.getMessage.contains("broadcast build table retains about")) shouldBe false
    hashedThrow.getMessage should include("string shuffle-hash build piece retains about")

  override protected def sortMergeSpillText: String = "string outer sort-merge spill"

  override protected def presentPairs: Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 1, "b" -> 2), 4)
  override protected def otherPairs: Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 10, "c" -> 3), 4)
  override protected def rowPathLeft: Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 1, "a" -> 2, "b" -> 3, "z" -> 0), 4)
  override protected def rowPathRight: Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 10, "a" -> 11, "c" -> 4), 4)
  override protected def emptyPairs: Dataset[(String, Int)] =
    presentPairs.filterKeys((_: String) => false)
  override protected def budgetRight: Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 10), 4)
  override protected def nullValueLeft: Dataset[(String, Int)] =
    DatasetPlans(
      Plan.Source(
        Seq(Partition(Seq("red" -> 1, erasedNullValue("blue")))),
      ),
    )
  override protected def nullValueRight: Dataset[(String, Int)] =
    DatasetPlans(
      Plan.Source(
        Seq(Partition(Seq("blue" -> 2, erasedNullValue("red")))),
      ),
    )
  override protected def nullKeyLeft: Dataset[(String, Int)] =
    DatasetPlans(
      Plan.Source(
        Seq(
          Partition(Seq("a" -> 1, nullKey(9), "" -> 2)),
        ),
      ),
    )
  override protected def nullKeyRight: Dataset[(String, Int)] =
    DatasetPlans(
      Plan.Source(
        Seq(
          Partition(Seq("" -> 20, nullKey(8), "a" -> 10)),
        ),
      ),
    )

  it should "match row path across multiple partitions with distinct dictionaries, nulls, and empty partitions" in {
    val left = DatasetPlans(
      Plan.Source(
        Seq(
          Partition(Seq.empty[(String, Int)]),
          Partition(Seq("k0" -> 1, "k1" -> 2, nullKey(7), "k0" -> 3, "" -> 4)),
          Partition(Seq("k2" -> 5, "k3" -> 6, "k1" -> 7, "onlyLeft" -> 8)),
          Partition(Seq("k4" -> 9, "k2" -> 10, nullKey(11))),
        ),
      ),
    )
    val right = DatasetPlans(
      Plan.Source(
        Seq(
          Partition(Seq("k3" -> 30, "onlyRight" -> 40, "" -> 50)),
          Partition(Seq.empty[(String, Int)]),
          Partition(Seq("k0" -> 10, nullKey(99), "k1" -> 20, "k0" -> 11)),
        ),
      ),
    )
    val hint = TypedJoin.hint(Some(Plan.JoinStrategy.ShuffleHash))
    Seq(
      TypedJoin.leftOuter(left.plan, right.plan, hint),
      TypedJoin.rightOuter(left.plan, right.plan, hint),
      TypedJoin.fullOuter(left.plan, right.plan, hint),
    ).foreach { plan =>
      ran(plan) should be > 0
      same(DatasetPlans(plan))
    }
  }

  it should "stay deterministic across repeated and concurrent queries on the same string collection" in {
    val left = DatasetPlans.fromIterable((0 until 500).map(i => s"k${i % 120}" -> i), 4)
    val right =
      DatasetPlans.fromIterable((0 until 300).map(i => s"k${(i * 3) % 180}" -> (i * 10)), 4)
    val hint = TypedJoin.hint(Some(Plan.JoinStrategy.ShuffleHash))
    val leftPlan = TypedJoin.leftOuter(left.plan, right.plan, hint)
    val rightPlan = TypedJoin.rightOuter(left.plan, right.plan, hint)
    val fullPlan = TypedJoin.fullOuter(left.plan, right.plan, hint)
    same(DatasetPlans(leftPlan))
    same(DatasetPlans(rightPlan))
    same(DatasetPlans(fullPlan))
    // Narrowed key/value projections after full-batch encoding must also match.
    left.keys.collect().toList should contain theSameElementsAs row(left.keys.collect().toList)
    left.values.collect().toList should contain theSameElementsAs row(left.values.collect().toList)
    // Repeated runs return identical results.
    val expected = DatasetPlans(fullPlan).collect().toList
    (0 until 4).foreach { _ =>
      DatasetPlans(fullPlan).collect().toList should contain theSameElementsAs expected
    }
  }

  it should "not return stale cached encodings for a mutable source partition" in {
    val box = new MutablePairIterable(Vector("a" -> 1, "b" -> 2))
    val left = DatasetPlans(Plan.Source(Seq(Partition(box))))
    val right = DatasetPlans.fromIterable(Seq("a" -> 10, "c" -> 30), 2)
    val hint = TypedJoin.hint(Some(Plan.JoinStrategy.ShuffleHash))
    val plan = TypedJoin.leftOuter(left.plan, right.plan, hint)
    same(DatasetPlans(plan))
    box.append("c" -> 3)
    same(DatasetPlans(plan))
  }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class MutablePairIterable(initial: Vector[(String, Int)])
      extends Iterable[(String, Int)]:
    private var current = initial
    def append(pair: (String, Int)): Unit = current = current :+ pair
    def iterator: Iterator[(String, Int)] = current.iterator

  it should "match an empty string and keep each accent on its own side" in {
    accent should not be decomposed
    val left = DatasetPlans(
      Plan.Source(
        Seq(Partition(Seq("b" -> 1, "" -> 2, accent -> 3))),
      ),
    )
    val right = DatasetPlans(
      Plan.Source(
        Seq(Partition(Seq("" -> 10, "b" -> 20, decomposed -> 4))),
      ),
    )
    val plan = TypedJoin.fullOuter(left.plan, right.plan, TypedJoin.hint(None))
    ran(plan) should be > 0
    same(DatasetPlans(plan))
  }

  private def absentValue(
      side: String,
      leftValue: Int32Column,
      rightValue: Int32Column,
      row: Int,
  ): Unit =
    side match
      case "left" => absentCell(rightValue, row)
      case "right" => absentCell(leftValue, row)
      case "full" =>
        val leftMissing = leftValue.isAbsent(row)
        val rightMissing = rightValue.isAbsent(row)
        (leftMissing || rightMissing) shouldBe true
        absentCell(if (leftMissing) then leftValue else rightValue, row)
      case other => fail(s"unknown side $other")

  private def absentCell(column: Int32Column, row: Int): Unit =
    column.isAbsent(row) shouldBe true
    column.isValid(row) shouldBe false
    column.values(row) shouldBe 0

  private def utf8(batch: ColumnBatch): DictUtf8Column = batch.columns.headOption match
    case Some(column: DictUtf8Column) => column
    case other => fail(s"expected a dictionary key, found $other")

  private def stringPair(key: String, value: Int, valuePresent: Boolean): ColumnBatch =
    stringPairBatch(Array(key), Array(value), valuePresent)

  private def stringPairBatch(
      keys: Array[String],
      values: Array[Int],
      valuePresent: Boolean,
  ): ColumnBatch =
    val width = keys.length
    val keyColumn = DictUtf8Column.of(
      keys,
      Array.tabulate(width)(identity),
      Validity.allValid(width),
      width,
    )
    val valueColumn = Int32Column.of(values, Validity.pack(width, _ => valuePresent), width)
    new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int32),
      Vector(keyColumn, valueColumn),
      width,
    )
