package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{Partition, Plan, TypedJoin}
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

  override protected def presentPairs: DistCollection[(String, Int)] =
    DistCollection(Seq("a" -> 1, "b" -> 2), 4)
  override protected def otherPairs: DistCollection[(String, Int)] =
    DistCollection(Seq("a" -> 10, "c" -> 3), 4)
  override protected def rowPathLeft: DistCollection[(String, Int)] =
    DistCollection(Seq("a" -> 1, "a" -> 2, "b" -> 3, "z" -> 0), 4)
  override protected def rowPathRight: DistCollection[(String, Int)] =
    DistCollection(Seq("a" -> 10, "a" -> 11, "c" -> 4), 4)
  override protected def emptyPairs: DistCollection[(String, Int)] =
    presentPairs.filterKeys((_: String) => false)
  override protected def budgetRight: DistCollection[(String, Int)] =
    DistCollection(Seq("a" -> 10), 4)
  override protected def nullValueLeft: DistCollection[(String, Int)] =
    DistCollection(
      Plan.Source(
        Seq(Partition(Seq("red" -> 1, erasedNullValue("blue")))),
      ),
    )
  override protected def nullValueRight: DistCollection[(String, Int)] =
    DistCollection(
      Plan.Source(
        Seq(Partition(Seq("blue" -> 2, erasedNullValue("red")))),
      ),
    )
  override protected def nullKeyLeft: DistCollection[(String, Int)] =
    DistCollection(
      Plan.Source(
        Seq(
          Partition(Seq("a" -> 1, nullKey(9), "" -> 2)),
        ),
      ),
    )
  override protected def nullKeyRight: DistCollection[(String, Int)] =
    DistCollection(
      Plan.Source(
        Seq(
          Partition(Seq("" -> 20, nullKey(8), "a" -> 10)),
        ),
      ),
    )

  it should "match an empty string and keep each accent on its own side" in {
    accent should not be decomposed
    val left = DistCollection(
      Plan.Source(
        Seq(Partition(Seq("b" -> 1, "" -> 2, accent -> 3))),
      ),
    )
    val right = DistCollection(
      Plan.Source(
        Seq(Partition(Seq("" -> 10, "b" -> 20, decomposed -> 4))),
      ),
    )
    val plan = TypedJoin.fullOuter(left.plan, right.plan, TypedJoin.hint(None))
    ran(plan) should be > 0
    same(DistCollection(plan))
  }

  it should "keep colliding build strings on their own chains" in {
    // Same hashCode, different strings: the build table must keep them apart.
    "Aa".hashCode() shouldBe "BB".hashCode()
    val build = DistCollection(
      Plan.Source(Seq(Partition(Seq("Aa" -> 1, "BB" -> 2, "Aa" -> 3, "" -> 4)))),
    )
    val probe = DistCollection(
      Plan.Source(Seq(Partition(Seq("Aa" -> 10, "BB" -> 20, "" -> 30, "CC" -> 40)))),
    )
    Seq("left", "right", "full").foreach { side =>
      withClue(s"$side: ") {
        val plan = outerPlan(side, build, probe, None)
        ran(plan) should be > 0
        same(DistCollection(plan))
      }
    }
  }

  it should "grow the build table across several sizes" in {
    // Sizes across the table's growth steps (8/9, 16/17, 32/33, ...) and past the map's initial
    // capacity and resize threshold, so every grow and resize path sees the same results.
    Seq(1, 9, 17, 33, 769, 1025, 4097).foreach { size =>
      withClue(s"size=$size: ") {
        val keys = (0 until size).map(i => s"k$i")
        val build = DistCollection(Plan.Source(Seq(Partition(keys.map(k => (k, 1))))))
        val probeKeys = keys.take(1) ++ keys.slice(size / 2, size / 2 + 1) ++ keys.takeRight(1) ++
          Seq("never-built")
        val probe = DistCollection(Plan.Source(Seq(Partition(probeKeys.map(k => (k, 9))))))
        Seq("left", "right", "full").foreach { side =>
          val plan = outerPlan(side, build, probe, None)
          ran(plan) should be > 0
          same(DistCollection(plan))
        }
      }
    }
  }

  it should "never match a probe string the build never had, however often it probes" in {
    // A never-built probe string must not enter the build table: the build has two distinct keys
    // and two rows, so an insert-on-lookup would assign id 2 and walk off the head array.
    val build = DistCollection(Plan.Source(Seq(Partition(Seq("a" -> 1, "b" -> 2)))))
    val probe = DistCollection(
      Plan.Source(Seq(Partition(Seq("zzz" -> 9, "a" -> 3, "zzz" -> 8, "never" -> 7)))),
    )
    val plan = outerPlan("left", probe, build, None)
    ran(plan) should be > 0
    same(DistCollection(plan))
    val (parts, absent) = outerColumns(plan, "never-built")
    parts.foreach { batch =>
      val keys = utf8(batch)
      val rows = typedRows(batch, absent)
      rows.length shouldBe batch.length
      rows.zipWithIndex.foreach { (row, at) =>
        if (keys.isValid(at)) then keys.dictionary(keys.codes(at)) shouldBe row._1
        row match
          case ("a", (3, Some(1))) => ()
          case ("zzz" | "never", (_, None)) => ()
          case other => fail(s"unexpected row $other")
      }
    }
  }

  it should "keep duplicate build keys' matches" in {
    // One id per distinct build string: the three "a" rows share a chain and all three match.
    val build = DistCollection(
      Plan.Source(Seq(Partition(Seq("a" -> 1, "b" -> 2, "a" -> 3, "a" -> 4)))),
    )
    val probe = DistCollection(Plan.Source(Seq(Partition(Seq("a" -> 10, "b" -> 20)))))
    val plan = outerPlan("left", probe, build, None)
    ran(plan) should be > 0
    same(DistCollection(plan))
    val (parts, absent) = outerColumns(plan, "duplicate build keys")
    val matches = parts.iterator.flatMap(batch => typedRows(batch, absent)).toSeq
    matches should have length 4
    matches.filter(_._1 == "a").map(_._2._2) should contain theSameElementsAs
      Seq(Some(1), Some(3), Some(4))
    matches.filter(_._1 == "b").map(_._2._2) should contain theSameElementsAs Seq(Some(2))
  }

  it should "keep unmatched rows on each outer shape with a null build key and an empty string" in {
    // Left keeps every left row (z has no partner); right keeps every right row (c has no
    // partner, the null key is emitted once); full keeps both sides' unmatched rows. The "" key
    // is a real dictionary entry on both sides and matches.
    val left = DistCollection(
      Plan.Source(Seq(Partition(Seq("a" -> 1, "z" -> 5, "" -> 6)))),
    )
    val right = DistCollection(
      Plan.Source(Seq(Partition(Seq("a" -> 10, "c" -> 7, "" -> 8, nullKey(9))))),
    )
    Seq("left", "right", "full").foreach { side =>
      withClue(s"$side: ") {
        val plan = outerPlan(side, left, right, None)
        ran(plan) should be > 0
        same(DistCollection(plan))
      }
    }
  }

  /**
   * Decoded rows of a left outer batch (`AbsentSide.Right`): the probe value is a present raw
   * int, the build value is `None` exactly on an unmatched row. These cases have no null probe
   * value, so the raw slot is never null.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def typedRows(
      batch: ColumnBatch,
      absent: AbsentSide,
  ): Seq[(String, (Int, Option[Int]))] =
    decodeRows(batch, absent).asInstanceOf[Seq[(String, (Int, Option[Int]))]]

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
