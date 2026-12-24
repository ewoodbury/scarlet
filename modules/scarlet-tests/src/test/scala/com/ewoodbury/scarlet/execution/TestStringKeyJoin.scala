package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Partition, Plan}
import com.ewoodbury.scarlet.execution.SuiteFixtures.*
import com.ewoodbury.scarlet.execution.schema.KernelChoice

/**
 * Columnar inner shuffle-hash join of `(String, Int)` with `(String, Int)`.
 *
 * [[KeyedJoinSuite]] registers the six shared cases; this suite keeps the cases only the string
 * kind has, its key data, and its batch builders. The row path is the oracle. The two sides keep
 * independent dictionaries and match by string equality. A null key is dropped. `""` matches `""`.
 * A null value stays a clear validity bit.
 */
class TestStringKeyJoin extends KeyedJoinSuite[String, Int]("string"):

  private val accent = "é"
  private val decomposed = "e\u0301"
  private val tripleSchema = Vector(LogicalType.Utf8Dict, LogicalType.Int32, LogicalType.Int32)

  override protected def shapePrefix: String = "String"
  override protected def outerKind: PhysicalOp.Kind = PhysicalOp.Kind.StringOuter
  override protected def resetHashSpill(): Unit = StringHashJoinSpill.resetForTest()
  override protected def hashSpillFiles(): Long = StringHashJoinSpill.filesWrittenForTest
  override protected def innerSmLabel: String = "inner"

  it should "concatenate a union of two string joins" in {
    val left = DatasetPlans.fromIterable(Seq("a" -> 1, "b" -> 2), 2)
    val right = DatasetPlans.fromIterable(Seq("a" -> 10, "b" -> 20), 2)
    val joined = left.join(right)
    val expected = Seq("a" -> ((1, 10)), "b" -> ((2, 20)))
    val union = joined.union(joined)

    PhysicalPlanner.lower(union.plan).map(_.shape).getOrElse(fail("union did not lower")) should
      startWith("Union(")
    val columnar = union.collect().toList
    columnar should contain theSameElementsAs expected ++ expected
    columnar should contain theSameElementsAs row(union.collect().toList)
  }

  it should "match an empty string and drop a null key" in {
    // `""` and a null key both hash to 0. Only the present empty string matches.
    val left = DatasetPlans.fromIterable(Seq("" -> 1, nullKey(9), "red" -> 2), 2)
    val right = DatasetPlans.fromIterable(Seq("" -> 10, nullKey(8), "blue" -> 3), 2)
    agree(left.join(right), Seq("" -> ((1, 10))))
  }

  it should "match the same strings when each side's dictionary order differs" in {
    val left = DatasetPlans(
      Plan.Source(
        Seq(
          Partition(Seq("b" -> 1, "a" -> 2)),
          Partition(Seq("a" -> 3)),
        ),
      ),
    )
    val right = DatasetPlans(
      Plan.Source(
        Seq(
          Partition(Seq("a" -> 10, "z" -> 7)),
          Partition(Seq("b" -> 20)),
        ),
      ),
    )
    agree(left.join(right), Seq("b" -> ((1, 20)), "a" -> ((2, 10)), "a" -> ((3, 10))))
  }

  it should "keep the probe dictionary when one partition shares the batch" in {
    val build = BatchCodec.stringIntPairs(Seq("b" -> 1, "a" -> 2))
    val probe = BatchCodec.stringIntPairs(Seq("a" -> 10, "z" -> 7, "b" -> 20))
    val probeDictionary = utf8(probe).dictionary
    val parts = StringHashJoin.inner(Vector(build), Vector(probe), partitions = 1, parallelism = 1)

    parts.length shouldBe 1
    val batch = parts.lift(0).getOrElse(fail("expected the one join partition"))
    val keys = utf8(batch)
    keys.dictionary should be theSameInstanceAs probeDictionary
    keys.dictionary.toSeq shouldBe Seq("a", "z", "b")
    val decoded = BatchCodec.decodeStringJoin(batch)
    decoded should contain theSameElementsAs Seq("a" -> ((2, 10)), "b" -> ((1, 20)))
    (0 until batch.length).foreach { row =>
      keys.dictionary(keys.codes(row)) match
        case "a" => keys.codes(row) shouldBe 0
        case "b" => keys.codes(row) shouldBe 2
        case other => fail(s"unexpected key $other")
    }
    assertPresent(batch, part = 0, parts = 1)
  }

  it should "not match a precomposed accent with its decomposed form" in {
    accent should not be decomposed
    val both = DatasetPlans
      .fromIterable(Seq(accent -> 1, decomposed -> 2), 1)
      .join(
        DatasetPlans.fromIterable(Seq(accent -> 10, decomposed -> 20), 1),
      )
    val crossed = DatasetPlans
      .fromIterable(Seq(accent -> 1), 1)
      .join(
        DatasetPlans.fromIterable(Seq(decomposed -> 10), 1),
      )
    agree(both, Seq(accent -> ((1, 10)), decomposed -> ((2, 20))))
    agree(crossed, Seq.empty)
  }

  it should "return an empty batch per partition when a side or the matches are empty" in {
    val present = DatasetPlans.fromIterable(Seq("a" -> 1, "b" -> 2), 2)
    val other = DatasetPlans.fromIterable(Seq("a" -> 10), 1)
    val emptyBuild = present.filterKeys((_: String) => false).join(other)
    val emptyProbe = present.join(other.filterKeys((_: String) => false))
    val unmatched = present.join(DatasetPlans.fromIterable(Seq("c" -> 3, "d" -> 4), 2))

    PhysicalPlanner.lower(emptyBuild.plan).map(_.shape) shouldBe Some(
      "StringBroadcastJoin(FilterKey(Scan), Scan)",
    )
    PhysicalPlanner.lower(emptyProbe.plan).map(_.shape) shouldBe Some(
      "StringHashJoin(Exchange(Scan), Exchange(FilterKey(Scan)))",
    )
    agree(emptyBuild, Seq.empty)
    agree(emptyProbe, Seq.empty)
    agree(unmatched, Seq.empty)

    val once = StringHashJoin.inner(
      Vector.empty,
      Vector(BatchCodec.stringIntPairs(Seq("a" -> 1))),
      partitions = 4,
      parallelism = 1,
    )
    val twice = StringHashJoin.inner(
      Vector.empty,
      Vector(BatchCodec.stringIntPairs(Seq("a" -> 1))),
      partitions = 4,
      parallelism = 1,
    )
    once.length shouldBe 4
    once.zip(twice).foreach { (left, right) =>
      left should not be theSameInstanceAs(right)
      left.length shouldBe 0
      left.schema shouldBe tripleSchema
    }
    once.zip(once.drop(1)).foreach { (left, right) =>
      left should not be theSameInstanceAs(right)
    }
  }

  it should "lower a filter or mapValues under the join" in {
    val left =
      DatasetPlans
        .fromIterable(Seq("a" -> 1, "b" -> 2, "a" -> 3), 2)
        .filterKeys((key: String) => keep(key, "b"))
    val right =
      DatasetPlans.fromIterable(Seq("a" -> 10, "c" -> 4), 2).mapValues((value: Int) => value + 1)
    val joined = left.join(right)
    val byValue = DatasetPlans
      .fromIterable(Seq("a" -> 1, "a" -> 0), 1)
      .filterValues((value: Int) => value > 0)
      .join(DatasetPlans.fromIterable(Seq("a" -> 5), 1))

    PhysicalPlanner.lower(joined.plan).map(_.shape) shouldBe Some(
      "StringHashJoin(Exchange(FilterKey(Scan)), Exchange(MapValue(Scan)))",
    )
    PhysicalPlanner.lower(byValue.plan).map(_.shape) shouldBe Some(
      "StringBroadcastJoin(FilterValue(Scan), Scan)",
    )
    agree(joined, Seq("a" -> ((1, 11)), "a" -> ((3, 11))))
    agree(byValue, Seq("a" -> ((1, 5))))
  }

  it should "keep keys, values, and a filter above the join on the row path" in {
    val joined = DatasetPlans
      .fromIterable(Seq("a" -> 1, "b" -> 2), 2)
      .join(DatasetPlans.fromIterable(Seq("a" -> 10), 1))
    val keys = joined.keys
    val values = joined.values
    val filtered = joined.filter { case (_, (left, _)) => left > 0 }

    PhysicalPlanner.lower(keys.plan) shouldBe Option.empty[PhysicalOp]
    PhysicalPlanner.lower(values.plan) shouldBe Option.empty[PhysicalOp]
    PhysicalPlanner.lower(filtered.plan) shouldBe Option.empty[PhysicalOp]
    keys.collect().toList should contain theSameElementsAs row(keys.collect().toList)
    values.collect().toList should contain theSameElementsAs row(values.collect().toList)
    filtered.collect().toList should contain theSameElementsAs row(filtered.collect().toList)
  }

  it should "keep a matched null value and leave that bit clear" in {
    val source = DatasetPlans(
      Plan.Source(Seq(Partition(Seq("red" -> 1, erasedNullValue("red"))))),
    )
    val joined = source.join(DatasetPlans.fromIterable(Seq("red" -> 2), 1))
    PhysicalPlanner.lower(joined.plan).map(_.shape) shouldBe Some(
      "StringBroadcastJoin(Scan, Scan)",
    )
    TypedActs.tryRun(joined.plan).isDefined shouldBe true
    val collected = joined.collect().toList
    shown(collected) should contain theSameElementsAs shown(row(joined.collect().toList))
    shown(collected) should contain("red,null,2")

    val missing = new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int32),
      Vector(DictUtf8Column(Seq("a")), Int32Column.fromNullable(Seq(None))),
      1,
    )
    val probe = BatchCodec.stringIntPairs(Seq("a" -> 1))
    keptNull(
      StringHashJoin.inner(Vector(missing), Vector(probe), partitions = 1, parallelism = 1),
      nullOnLeft = true,
    )
    keptNull(
      StringHashJoin.inner(Vector(probe), Vector(missing), partitions = 1, parallelism = 1),
      nullOnLeft = false,
    )
  }

  // --- shared-case data ------------------------------------------------------------------

  override protected def duplicateLeft: Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 1, "a" -> 2, "b" -> 3), 2)
  override protected def duplicateRight: Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 10, "a" -> 11, "c" -> 4), 2)
  override protected def duplicateExpected: Iterable[Product] =
    Seq(
      "a" -> ((1, 10)),
      "a" -> ((1, 11)),
      "a" -> ((2, 10)),
      "a" -> ((2, 11)),
    )

  override protected def broadcastEmptyPairs(width: Int): Dataset[(String, Int)] =
    broadcastPresentPairs(width).filterKeys((_: String) => false)
  override protected def broadcastPresentPairs(width: Int): Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 2, "b" -> 5, "" -> 7), width)
  override protected def broadcastDuplicatesLeft(width: Int): Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 10, "a" -> 11, "b" -> 20), width)
  override protected def broadcastDuplicatesRight(width: Int): Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 100, "a" -> 101, "c" -> 30), width)
  override protected def broadcastDuplicatesExpected: Iterable[Product] =
    Seq(
      "a" -> ((10, 100)),
      "a" -> ((10, 101)),
      "a" -> ((11, 100)),
      "a" -> ((11, 101)),
    )
  override protected def broadcastNullKeysLeft(width: Int): Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 10, nullKey(99), "d" -> 40), width)
  override protected def broadcastNullKeysRight(width: Int): Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 100, nullKey(7), "d" -> 8), width)
  override protected def broadcastNullKeysExpected: Iterable[Product] =
    Seq("a" -> ((10, 100)), "d" -> ((40, 8)))

  override protected def extraBroadcastGroups(width: Int): Unit =
    broadcastAgrees(
      DatasetPlans
        .fromIterable(Seq("" -> 1, nullKey(9)), width)
        .broadcastJoin(
          DatasetPlans.fromIterable(Seq("" -> 10, nullKey(8)), width),
        ),
      Seq("" -> ((1, 10))),
      width,
    )
    accent should not be decomposed
    broadcastAgrees(
      DatasetPlans
        .fromIterable(Seq(accent -> 1), width)
        .broadcastJoin(
          DatasetPlans.fromIterable(Seq(decomposed -> 10), width),
        ),
      Seq.empty,
      width,
    )
    broadcastAgrees(
      DatasetPlans
        .fromIterable(Seq(accent -> 1, decomposed -> 2), width)
        .broadcastJoin(
          DatasetPlans.fromIterable(Seq(accent -> 10, decomposed -> 20), width),
        ),
      Seq(accent -> ((1, 10)), decomposed -> ((2, 20))),
      width,
    )

  override protected def broadcastNullValues(width: Int): Unit =
    val nullValuesLeft = DatasetPlans(
      Plan.Source(Seq(Partition(Seq("red" -> 10, erasedNullValue("blue"))))),
    )
    val nullValuesRight = DatasetPlans(
      Plan.Source(Seq(Partition(Seq(erasedNullValue("red"), "blue" -> 20)))),
    )
    val joined = nullValuesLeft.broadcastJoin(nullValuesRight)
    val collected = joined.collect().toList
    val nullValues = Seq("red,10,null", "blue,null,20")
    shown(collected) should contain theSameElementsAs nullValues
    shown(collected) should contain theSameElementsAs shown(row(joined.collect().toList))
    tripleBatches(joined.plan).length shouldBe 1

  override protected def lowerLeft: Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 1, "b" -> 2), 4)
  override protected def lowerRight: Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 10, "c" -> 3), 4)

  override protected def budgetLeft: Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 10, "b" -> 20), 1)
  override protected def budgetRight: Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 100, "a" -> 101, "c" -> 30), 1)
  override protected def budgetEstimate: (Int, Long) =
    val rightOp =
      PhysicalPlanner.lower(budgetRight.plan).getOrElse(fail("right scan did not lower"))
    val batches = RunColumns.interpret(rightOp) match
      case Executor.Columns.StringPairs(parts) => parts
      case other => fail(s"expected string pairs, got $other")
    val buildBatch = ColumnBatches.concat(batches)
    val rows = buildBatch.length
    val estimate = StringHashJoinSpill.retainedBytes(
      rows,
      StringHashCount.dictionaryEntries(buildBatch),
      StringHashCount.dictionaryBytes(buildBatch),
    )
    (rows, estimate)

  override protected def hashOuterLeft: Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 1, "b" -> 2), 2)
  override protected def hashOuterRight: Dataset[(String, Int)] =
    DatasetPlans.fromIterable(Seq("a" -> 10, "c" -> 3), 2)

  // --- agree hooks and helpers ------------------------------------------------------------

  override protected def agree(joined: Dataset[Row], expected: Iterable[Product]): Unit =
    val columnar = joined.collect().toList
    columnar should contain theSameElementsAs expected
    columnar should contain theSameElementsAs row(joined.collect().toList)
    PhysicalPlanner.lower(joined.plan) match
      case Some(PhysicalOp.TypedJoin(_, _, KernelChoice.StringHashJoin, _, _)) =>
        val parts = tripleBatches(joined.plan)
        parts.length shouldBe EngineConfig.get.defaultPartitions
        parts.zipWithIndex.foreach { (batch, index) =>
          assertPresent(batch, index, parts.length)
        }
      case Some(PhysicalOp.TypedJoin(_, _, KernelChoice.StringBroadcastJoin, _, _)) => ()
      case other => fail(s"expected a string join, got $other")

  override protected def tripleBatches(plan: Plan[?]): Vector[ColumnBatch] =
    val lowered =
      PhysicalPlanner.lower(plan).getOrElse(fail(s"expected a lowered plan, got $plan"))
    RunColumns.interpret(lowered) match
      case Executor.Columns.StringTriples(parts) => parts
      case other => fail(s"expected string triples, got $other")

  private def assertPresent(batch: ColumnBatch, part: Int, parts: Int): Unit =
    batch.schema shouldBe tripleSchema
    val decoded = BatchCodec.decodeStringJoin(batch)
    decoded.length shouldBe batch.length
    batch.columns.toList match
      case (keys: DictUtf8Column) :: (left: Int32Column) :: (right: Int32Column) :: Nil =>
        (0 until batch.length).foreach { row =>
          keys.isValid(row) shouldBe true
          left.isValid(row) shouldBe true
          right.isValid(row) shouldBe true
        }
        if (keys.validity.capacity > batch.length) then
          keys.validity.isValid(batch.length) shouldBe false
          left.validity.isValid(batch.length) shouldBe false
          right.validity.isValid(batch.length) shouldBe false
        decoded.foreach { (key, _) =>
          Math.floorMod(StringHash.hash(key), parts) shouldBe part
        }
      case other => fail(s"expected a string join batch, found $other")

  private def utf8(batch: ColumnBatch): DictUtf8Column = batch.columns.toList match
    case (column: DictUtf8Column) :: _ => column
    case other => fail(s"expected a dictionary key, found $other")

  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private def keep(key: String, dropped: String): Boolean = key match
    case found if found == dropped => false
    case _ => true

  private def keptNull(parts: Vector[ColumnBatch], nullOnLeft: Boolean): Unit =
    parts.length shouldBe 1
    val batch = parts.lift(0).getOrElse(fail("missing partition"))
    batch.length shouldBe 1
    batch.columns.toList match
      case (keys: DictUtf8Column) :: (left: Int32Column) :: (right: Int32Column) :: Nil =>
        keys.isValid(0) shouldBe true
        keys.dictionary(keys.codes(0)) shouldBe "a"
        left.isAbsent(0) shouldBe false
        right.isAbsent(0) shouldBe false
        if (nullOnLeft) then
          left.isValid(0) shouldBe false
          right.isValid(0) shouldBe true
          right.values(0) shouldBe 1
        else
          right.isValid(0) shouldBe false
          left.isValid(0) shouldBe true
          left.values(0) shouldBe 1
      case other => fail(s"expected a string join batch, found $other")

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
    rows.toSeq.map { row =>
      val values = row.productElement(1).asInstanceOf[Product]
      Seq(row.productElement(0), values.productElement(0), values.productElement(1))
        .map {
          case null => "null"
          case value: Int => String.valueOf(value)
          case value: String => value
          case _ => "other"
        }
        .mkString(",")
    }
