package com.ewoodbury.scarlet.columnar
import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.ScarletConf
import com.ewoodbury.scarlet.execution.{ColumnarPlanner, ExecutionModuleSupport}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check

/**
 * Int and long `groupByKey` spill, one table row per kind. Groups are compared with the in-memory
 * kernel. Spill off matches that kernel and writes nothing. Spill on slices an over-budget bucket
 * in input order. Each kind's estimate is a literal byte count (4-byte vs 8-byte keys), never the
 * estimate under test. The string kind has its own suite.
 */
class TestGroupByKeySpill extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  import TestGroupByKeySpill.*

  private val originalConf = ScarletConf.get
  private val morselRows = 4
  private val spillingRows = 9

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    kinds.foreach(_.spill.resetForTest())

  override def afterEach(): Unit =
    ScarletConf.set(originalConf)
    ScarletRuntime.get.shuffle.clear()
    kinds.foreach(_.spill.resetForTest())
    super.afterEach()

  kinds.foreach { kind =>
    import kind.spill

    s"the ${kind.name} estimate" should "charge the literal table bytes per row count" in {
      kind.bytes.foreach { (rows, bytes) =>
        withClue(s"rows=$rows: ")(kind.rowBytes(rows) shouldBe bytes)
      }
    }

    s"${kind.name} spill off" should "match the in-memory groups at a tiny budget and write no file" in {
      val batch = kind.distinct(spillingRows)
      val memory = rowsOf(inMemory(kind, Vector(batch)))
      withConf(kind, enabled = false, budget = 1L) { dir =>
        rowsOf(group(kind, Vector(batch))) shouldBe memory
        spill.filesWrittenForTest shouldBe 0L
        spill.lastDirectoryForTest shouldBe ""
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"an empty ${kind.name} input" should "publish one empty batch per partition at budget 0 and write nothing" in {
      List(false, true).foreach { enabled =>
        withConf(kind, enabled, budget = 0L) { dir =>
          val missing = kind.groupBy(Vector.empty, 4, 2)
          val present = kind.groupBy(Vector(kind.pairs(Seq.empty)), 3, 1)
          missing.length shouldBe 4
          present.length shouldBe 3
          (missing ++ present).foreach { grouped =>
            grouped.groups shouldBe 0
            grouped.offsets shouldBe Seq(0)
          }
          spill.filesWrittenForTest shouldBe 0L
          SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
        }
      }
    }

    s"a ${kind.name} bucket at the budget" should "write nothing" in {
      val batch = kind.distinct(8)
      val memoryRows = rowsOf(inMemory(kind, Vector(batch)))
      withConf(kind, enabled = true, budget = kind.literal(8)) { dir =>
        rowsOf(group(kind, Vector(batch))) shouldBe memoryRows
        spill.filesWrittenForTest shouldBe 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"distinct ${kind.name} keys" should "spill over the budget and keep first-seen order" in {
      val batch = kind.pairs(kind.distinctKeys.zipWithIndex.map((key, at) => (key, at.toLong)))
      val memoryRows = rowsOf(inMemory(kind, Vector(batch)))
      memoryRows.map(_._1) shouldBe kind.distinctKeys
      memoryRows.headOption shouldBe kind.distinctKeys.headOption.map(_ -> Seq(0L))
      withConf(kind, enabled = true, budget = kind.literal(morselRows)) { dir =>
        rowsOf(group(kind, Vector(batch))) shouldBe memoryRows
        spill.filesWrittenForTest should be > 1L
        Path.of(spill.lastDirectoryForTest) shouldBe dir
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"one hot ${kind.name} key" should "append values in input order across morsels" in {
      val values = (0 until spillingRows).map(_.toLong)
      val batch = kind.pairs(values.map(value => (7L, value)))
      val memoryRows = rowsOf(inMemory(kind, Vector(batch)))
      memoryRows shouldBe Seq((7L, values))
      withConf(kind, enabled = true, budget = kind.literal(morselRows)) { dir =>
        rowsOf(group(kind, Vector(batch))) shouldBe memoryRows
        spill.filesWrittenForTest should be > 1L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"${kind.name} spill on at budget 1" should "refuse a morsel and leave no file" in {
      val batch = kind.pairs(Seq(4L -> 1L))
      withConf(kind, enabled = true, budget = 1L, batchSize = 8) { dir =>
        val refused = the[ClosedKernelRefusal] thrownBy group(kind, Vector(batch))
        refused.rows shouldBe 1L
        refused.bytes shouldBe kind.literal(1)
        refused.budget shouldBe 1L
        spill.filesWrittenForTest shouldBe 0L
        Path.of(spill.lastDirectoryForTest) shouldBe dir
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"a null ${kind.name} key" should "be dropped when the bucket spills" in {
      val keys =
        kind.column(Array(1L, 2L, 1L, 3L, 4L, 5L, 6L, 7L, 8L, 1L), Validity.pack(10, _ != 1))
      val values =
        kind.column(Array(10L, 99L, 11L, 30L, 40L, 50L, 60L, 70L, 80L, 12L), Validity.allValid(10))
      val batch = new ColumnBatch(Vector(kind.keyType, kind.keyType), Vector(keys, values), 10)
      val memoryRows = rowsOf(inMemory(kind, Vector(batch)))
      memoryRows.flatMap(_._2) should not contain 99L
      withConf(kind, enabled = true, budget = kind.literal(morselRows)) { dir =>
        rowsOf(group(kind, Vector(batch))) shouldBe memoryRows
        spill.filesWrittenForTest should be > 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"a clear ${kind.name} value bit" should "throw before a file is opened" in {
      val batch = new ColumnBatch(
        Vector(kind.keyType, kind.keyType),
        Vector(
          kind.column(Array(1L, 2L), Validity.allValid(2)),
          kind.column(Array(10L, 0L), Validity.pack(2, _ != 1)),
        ),
        2,
      )
      withConf(kind, enabled = true, budget = 1L) { dir =>
        val refused = the[IllegalArgumentException] thrownBy group(kind, Vector(batch))
        refused.getMessage should include("clear value bit")
        spill.filesWrittenForTest shouldBe 0L
        spill.lastDirectoryForTest shouldBe ""
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"empty ${kind.name} buckets" should "stay empty when another bucket spills" in {
      val values = (0 until spillingRows).map(_.toLong)
      val batch = kind.pairs(values.map(value => (kind.minKey, value)))
      withConf(kind, enabled = true, budget = kind.literal(morselRows)) { dir =>
        val parts = kind.groupBy(Vector(batch), 4, 2)
        parts.length shouldBe 4
        // The minimum key hashes to bucket 0 for both kinds.
        Check.at(parts, 0).rows shouldBe Seq((kind.minKey, values))
        parts.drop(1).foreach(_.groups shouldBe 0)
        spill.filesWrittenForTest should be > 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }
  }

  "an int survivor index" should "spill kept rows and omit dropped rows" in {
    val pairs = (0 until spillingRows).flatMap(key => Seq((key, key), (99, -1)))
    val batch = BatchCodec.intPairs(pairs)
    val selected = Selected(batch, Array.tabulate(spillingRows)(key => key * 2), spillingRows)
    def selectedRows = GroupByKey
      .int32Selected(Vector(selected), partitions = 1, parallelism = 1)
      .flatMap(_.rows.map((key, values) => (key, values.toSeq)))
    val memoryRows =
      withConf(IntKind, enabled = false, budget = IntKind.literal(64))(_ => selectedRows)
    memoryRows.map(_._1) should not contain 99
    withConf(IntKind, enabled = true, budget = IntKind.literal(morselRows)) { dir =>
      selectedRows shouldBe memoryRows
      GroupByKeySpill.filesWrittenForTest should be > 0L
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
    }
  }

  "int groupByKey" should "match the row path through a spilled collect and keep its shape" in {
    val keys = Array.tabulate(spillingRows)(identity)
    val values = Array.tabulate(spillingRows)(key => key * 2)
    withConf(IntKind, enabled = true, budget = IntKind.literal(morselRows), partitions = 1) {
      dir =>
        val grouped = DistCollection.ofIntPairs(keys, values, 1).groupByKey
        val (found, batches) = ColumnMetrics.withSink(new CountingSink) {
          valuesByKey(grouped.collect()) -> ColumnMetrics.batchCount
        }
        ColumnarPlanner.lower(grouped.plan).map(_.shape) shouldBe Some(
          "GroupByKey(Exchange(Scan))",
        )
        batches should be > 0L
        found shouldBe valuesByKey(row(grouped.collect()))
        found shouldBe (0 until spillingRows).map(key => key -> Seq(key * 2)).toMap
        GroupByKeySpill.filesWrittenForTest should be > 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
    }
  }

  "a filtered long collect" should "match the row path and spill the kept rows" in {
    val keys = Array(1L, 1L << 32, Long.MinValue, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L)
    val values = Array.tabulate(keys.length)(_.toLong)
    withConf(LongKind, enabled = true, budget = LongKind.literal(morselRows), partitions = 1) {
      dir =>
        val filtered = DistCollection
          .ofLongPairs(keys, values, 1)
          .filterKeys((key: Long) => key != Long.MinValue)
          .filterValues((value: Long) => value != (keys.length - 1).toLong)
          .groupByKey
        val (found, batches) = ColumnMetrics.withSink(new CountingSink) {
          valuesByKey(filtered.collect()) -> ColumnMetrics.batchCount
        }
        val shape = ColumnarPlanner.lower(filtered.plan).map(_.shape).getOrElse(fail("row path"))
        shape shouldBe "GroupByKey(Exchange(FilterValue(FilterKey(Scan))))"
        batches should be > 0L
        found shouldBe valuesByKey(row(filtered.collect()))
        found.contains(Long.MinValue) shouldBe false
        found.contains(1L) shouldBe true
        found.contains(1L << 32) shouldBe true
        found(1L) should not be found(1L << 32)
        LongGroupByKeySpill.filesWrittenForTest should be > 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
    }
  }

  private def inMemory(kind: Kind, batches: Vector[ColumnBatch]): Vector[Grouped] =
    withConf(kind, enabled = false, budget = kind.literal(64))(_ => group(kind, batches))

  /** Uses the configuration the caller installed. Does not open its own store directory. */
  private def group(kind: Kind, batches: Vector[ColumnBatch]): Vector[Grouped] =
    val result = kind.groupBy(batches, 1, 2)
    result.length shouldBe 1
    result

  private def rowsOf(parts: Vector[Grouped]): Seq[(Long, Seq[Long])] =
    parts.flatMap(_.rows)

  private def valuesByKey[K, V](rows: Iterable[(K, Iterable[V])]): Map[K, Seq[V]] =
    rows.map { case (key, values) => key -> values.toSeq }.toMap

  private def row[A](body: => A): A =
    val saved = ScarletConf.get
    try
      ScarletConf.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      ScarletConf.set(saved)
      ScarletRuntime.get.shuffle.clear()

  private def withConf[A](
      kind: Kind,
      enabled: Boolean,
      budget: Long,
      batchSize: Int = morselRows,
      partitions: Int = 4,
  )(body: Path => A): A =
    val dir = Files.createTempDirectory(s"scarlet-${kind.name}-group-spill")
    kind.spill.resetForTest()
    ScarletConf.set(
      originalConf.copy(
        spillEnabled = enabled,
        spillBudgetBytes = budget,
        spillDirectory = dir.toString,
        columnarBatchSize = batchSize,
        columnarExecution = true,
        defaultShufflePartitions = partitions,
        threadPoolSize = 2,
        spillMaxFiles = SpillStore.DefaultMaxFiles,
        spillMaxBytes = SpillStore.DefaultMaxBytes,
      ),
    )
    try body(dir)
    finally
      ScarletConf.set(originalConf)
      kind.spill.resetForTest()
      SpillStore.listForTest(dir).foreach { path =>
        val _ = Files.deleteIfExists(path)
      }
      val _ = Files.deleteIfExists(dir)

object TestGroupByKeySpill:

  /** One kind's partitions with keys and values widened to `Long`. */
  final case class Grouped(groups: Int, offsets: Seq[Int], rows: Seq[(Long, Seq[Long])])

  final case class Kind(
      name: String,
      spill: GroupByKeySpillCore[?, ?, ?],
      rowBytes: Long => Long,
      /** `(rows, bytes)`: literal estimates, slots = `ColumnHash.tableSize(rows)` (16 up to 8). */
      bytes: Seq[(Long, Long)],
      keyType: LogicalType,
      pairs: Seq[(Long, Long)] => ColumnBatch,
      column: (Array[Long], Validity) => Column,
      distinctKeys: Seq[Long],
      minKey: Long,
      groupBy: (Vector[ColumnBatch], Int, Int) => Vector[Grouped],
  ):
    def literal(rows: Int): Long =
      bytes
        .collectFirst { case (at, value) if at == rows.toLong => value }
        .getOrElse(
          throw new IllegalArgumentException(s"no literal estimate for $rows rows"),
        )
    def distinct(rows: Int): ColumnBatch = pairs(
      (0 until rows).map(key => (key.toLong, key.toLong)),
    )

  /** 17 bytes per slot: 4-byte key, used byte, 4-byte head, tail, and count. */
  val IntKind: Kind = Kind(
    name = "int",
    spill = GroupByKeySpill,
    rowBytes = GroupByKeySpill.inputRowBytes,
    bytes = Seq(0L -> 0L, 1L -> 272L, 4L -> 272L, 8L -> 272L, 9L -> 544L, 64L -> 2176L),
    keyType = LogicalType.Int32,
    pairs = rows => BatchCodec.intPairs(rows.map((key, value) => (key.toInt, value.toInt))),
    column = (values, bits) => Int32Column.of(values.map(_.toInt), bits, values.length),
    distinctKeys = (0 until 9).map(_.toLong),
    minKey = Int.MinValue.toLong,
    groupBy = (batches, partitions, parallelism) =>
      GroupByKey.int32(batches, partitions, parallelism).map { grouped =>
        Grouped(
          grouped.groups,
          grouped.offsets.toSeq,
          grouped.rows.map((key, values) => (key.toLong, values.map(_.toLong).toSeq)),
        )
      },
  )

  /** 21 bytes per slot: the int layout with an 8-byte key. */
  val LongKind: Kind = Kind(
    name = "long",
    spill = LongGroupByKeySpill,
    rowBytes = LongGroupByKeySpill.inputRowBytes,
    bytes = Seq(0L -> 0L, 1L -> 336L, 4L -> 336L, 8L -> 336L, 9L -> 672L, 64L -> 2688L),
    keyType = LogicalType.Int64,
    pairs = rows => BatchCodec.longPairs(rows),
    column = (values, bits) => Int64Column.of(values, bits, values.length),
    distinctKeys = Seq(1L, 1L << 32, Long.MinValue, 2L, 3L, 4L, 5L, 6L, 7L),
    minKey = Long.MinValue,
    groupBy = (batches, partitions, parallelism) =>
      GroupByKey.int64(batches, partitions, parallelism).map { grouped =>
        Grouped(
          grouped.groups,
          grouped.offsets.toSeq,
          grouped.rows.map((key, values) => (key, values.toSeq)),
        )
      },
  )

  val kinds: Seq[Kind] = Seq(IntKind, LongKind)
