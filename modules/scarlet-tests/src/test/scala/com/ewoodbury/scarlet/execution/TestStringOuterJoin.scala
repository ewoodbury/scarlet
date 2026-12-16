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

  it should "chain repeated build keys newest-first and keep unused, null, and empty keys out" in {
    // Build side: dictionary ["a", "b", "unused"]. Rows 0, 1 and 3 use "a", row 2 uses "b",
    // row 4 is a null key whose code happens to be 0, and "unused" is an entry no row uses.
    val buildKeys = DictUtf8Column.of(
      Array("a", "b", "unused"),
      Array(0, 0, 1, 0, 0),
      Validity.pack(5, row => row != 4),
      5,
    )
    val build = new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int32),
      Vector(buildKeys, Int32Column.of(Array(10, 20, 30, 40, 50), Validity.allValid(5), 5)),
      5,
    )
    // Probe side: "a", "b", "unused", "" and a null probe key.
    val probeKeys = DictUtf8Column.of(
      Array("a", "b", "unused", ""),
      Array(0, 1, 2, 3, 0),
      Validity.pack(5, row => row != 4),
      5,
    )
    val probe = new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int32),
      Vector(probeKeys, Int32Column.of(Array(1, 2, 3, 4, 5), Validity.allValid(5), 5)),
      5,
    )
    val table = StringHashOuter.open(Vector(build), 1024L * 1024L)
    val out = table.probe(probe, preserveProbe = true)

    // The three "a" build rows emit newest-first (rows 3, 1, 0); "b" matches; "unused" and ""
    // match nothing and are kept with the build value absent; the null probe key is kept too,
    // with its key bit clear and a stored code of 0, which is not dictionary(0).
    val keys = utf8(out)
    keys.dictionary.toSeq shouldBe Seq("a", "b", "unused", "")
    keys.codes.take(7).toSeq shouldBe Seq(0, 0, 0, 1, 2, 3, 0)
    keys.isValid(6) shouldBe false
    int32(out, 1).values.take(7).toSeq shouldBe Seq(1, 1, 1, 2, 3, 4, 5)
    val buildValues = int32(out, 2)
    buildValues.values.take(7).toSeq shouldBe Seq(40, 20, 10, 30, 0, 0, 0)
    buildValues.isValid(3) shouldBe true
    buildValues.isAbsent(4) shouldBe true
    buildValues.isAbsent(5) shouldBe true
    buildValues.isAbsent(6) shouldBe true
  }

  it should "match every key across build-table growth past a thousand distinct strings" in {
    val keys = Array.tabulate(1500)(row => s"base$row")
    val build = stringPairBatch(keys, Array.tabulate(1500)(identity), valuePresent = true)
    val probeKeys = keys ++ Array.tabulate(500)(row => s"new$row")
    val probe = stringPairBatch(probeKeys, probeKeys.indices.toArray, valuePresent = true)
    val table = StringHashOuter.open(Vector(build), 1024L * 1024L)
    val out = table.probe(probe, preserveProbe = true)

    utf8(out).codes.toSeq shouldBe probeKeys.indices
    val buildValues = int32(out, 2)
    buildValues.values(0) shouldBe 0
    buildValues.values(1499) shouldBe 1499
    buildValues.isValid(1499) shouldBe true
    buildValues.isAbsent(1500) shouldBe true
    buildValues.isAbsent(1999) shouldBe true
  }

  it should "keep colliding build and probe strings distinct through the table" in {
    "Aa".hashCode() shouldBe "BB".hashCode()
    val build = stringPairBatch(Array("Aa", "BB"), Array(1, 2), valuePresent = true)
    val probeKeys = DictUtf8Column.of(
      Array("BB", "Aa"),
      Array(0, 1, 0),
      Validity.allValid(3),
      3,
    )
    val probe = new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int32),
      Vector(probeKeys, Int32Column.of(Array(10, 20, 30), Validity.allValid(3), 3)),
      3,
    )
    val table = StringHashOuter.open(Vector(build), 1024L * 1024L)
    val out = table.probe(probe, preserveProbe = true)

    utf8(out).dictionary.toSeq shouldBe Seq("BB", "Aa")
    utf8(out).codes.take(3).toSeq shouldBe Seq(0, 1, 0)
    int32(out, 2).values.take(3).toSeq shouldBe Seq(2, 1, 2)
    int32(out, 2).isValid(2) shouldBe true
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
