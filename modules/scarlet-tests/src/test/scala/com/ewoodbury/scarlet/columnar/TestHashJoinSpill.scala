package com.ewoodbury.scarlet.columnar

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.ColumnPipeline.JoinInput
import com.ewoodbury.scarlet.core.ScarletConf
import com.ewoodbury.scarlet.execution.{
  ColumnarPlanner,
  TypedActs
}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Int and long shuffle-hash join spill, one table row per kind. Each kind's build estimate is a
 * literal byte count, never the estimate under test. Kind-only cases follow the table. The string
 * kind has its own suite.
 */
class TestHashJoinSpill extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  import TestHashJoinSpill.*

  private val originalConf = ScarletConf.get

  override def afterEach(): Unit =
    ScarletConf.set(originalConf)
    kinds.foreach(_.spill.resetForTest())
    ScarletRuntime.get.shuffle.clear()

  kinds.foreach { kind =>
    import kind.{literal, spill}

    def join(build: Vector[ColumnBatch], probe: Vector[ColumnBatch]): Vector[ColumnBatch] =
      kind.join(build, probe)

    def triples(batches: Vector[ColumnBatch]): Seq[Triple] = batches.flatMap(kind.triples)

    def refusal(rows: Int, budget: Long): String =
      s"shuffle-hash build piece retains about ${literal(rows)} bytes for $rows rows, " +
        s"above the budget of $budget bytes"

    def fourHot = kind.pairs(
      rowsOf(0L, half, _.toLong) ++ rowsOf(4L, half, 1000L + _) ++ rowsOf(1L, half, 2000L + _) ++
        rowsOf(5L, half, 3000L + _),
    )

    def fourProbe = kind.pairs(Seq((0L, 7L), (4L, 8L), (1L, 9L), (5L, 10L)))

    def withConf(
        budget: Long,
        batchSize: Int = originalConf.columnarBatchSize,
        maxFiles: Int = SpillStore.DefaultMaxFiles,
    )(body: Path => Unit): Unit =
      withSpill(kind, enabled = true, budget, batchSize, maxFiles)(body)

    s"the ${kind.name} build estimate" should "charge the literal table bytes per row count" in {
      kind.bytes.foreach { (rows, bytes) =>
        withClue(s"rows=$rows: ")(kind.estimate(rows) shouldBe bytes)
      }
    }

    s"a skewed ${kind.name} bucket" should "spill two pieces and match the in-memory and row joins" in {
      val buildRows =
        rowsOf(0L, half, row => if (row == 0) then kind.wideValue else row.toLong) ++
          rowsOf(4L, half, 1000L + _)
      val probeRows = Seq((0L, 7L), (4L, 8L))
      val build = kind.pairs(buildRows)
      val probe = kind.pairs(probeRows)
      val memory = join(build, probe)
      val fromEngine = kind.rowJoin(buildRows, probeRows)
      Math.floorMod(kind.hash(0L), width) shouldBe Math.floorMod(kind.hash(4L), width)

      withConf(literal(half), batchSize = 8) { dir =>
        SpillStore.splitCount(half * 2, literal(half * 2), ScarletConf.get) shouldBe 2
        val spilled = join(build, probe)
        spilled.length shouldBe width
        spilled.map(_.length) shouldBe memory.map(_.length)
        val matches = ordered(triples(spilled))
        matches shouldBe ordered(triples(memory))
        matches shouldBe ordered(fromEngine)
        matches.exists { case (_, left, _) => left.contains(kind.wideValue) } shouldBe true
        // Four morsels per piece share one file. A second floorMod would keep both keys together.
        spill.filesWrittenForTest shouldBe 2L
        spill.openTablesForTest shouldBe 1
        Path.of(spill.lastDirectoryForTest) shouldBe dir
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"two hot ${kind.name} buckets" should "finish under a file cap that cannot hold both splits" in {
      // Key 5 shares bucket 1 with key 1 and separates at two pieces. Key 9 does not:
      // floorDiv(1, 4) and floorDiv(9, 4) are both even. For these keys the hash is the key.
      val memory = join(fourHot, fourProbe)
      withConf(literal(half), maxFiles = 3) { dir =>
        ordered(triples(join(fourHot, fourProbe))) shouldBe ordered(triples(memory))
        spill.filesWrittenForTest shouldBe 4L
        spill.openTablesForTest shouldBe 1
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    List(half - 1 -> "just under", half -> "at").foreach { (rows, where) =>
      s"a ${kind.name} bucket $where the budget" should "match the in-memory join and write no files" in {
        val build = kind.pairs(rowsOf(0L, rows, _.toLong))
        val probe = kind.pairs(Seq((0L, 7L)))
        val memory = join(build, probe)
        withConf(literal(half)) { dir =>
          val same = join(build, probe)
          same.map(_.length) shouldBe memory.map(_.length)
          triples(same) shouldBe triples(memory)
          spill.filesWrittenForTest shouldBe 0L
          spill.openTablesForTest shouldBe 0
          spill.lastDirectoryForTest shouldBe ""
          SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
        }
      }
    }

    s"${kind.name} spill disabled" should "ignore a budget the build exceeds and write no files" in {
      val build = kind.pairs(rowsOf(0L, half, _.toLong) ++ rowsOf(4L, half, 1000L + _))
      val probe = kind.pairs(Seq((0L, 7L), (4L, 8L)))
      val memory = join(build, probe)
      withSpill(kind, enabled = false, budget = 1L) { dir =>
        triples(join(build, probe)) shouldBe triples(memory)
        spill.filesWrittenForTest shouldBe 0L
        spill.openTablesForTest shouldBe 0
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"a single hot ${kind.name} key" should "throw the budget refusal and leave no files" in {
      val budget = literal(1)
      withConf(budget) { dir =>
        val caught = intercept[IllegalStateException] {
          join(kind.pairs(rowsOf(0L, 8, _.toLong)), kind.pairs(Seq((0L, 7L))))
        }
        caught.getMessage shouldBe refusal(8, budget)
        caught.getMessage should not include "broadcast"
        spill.filesWrittenForTest shouldBe 1L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"duplicate ${kind.name} keys" should "emit the full cartesian product" in {
      val copies = 4
      val partners = 3
      val build = kind.pairs(rowsOf(0L, copies, _ + 1L) ++ rowsOf(4L, copies, _ + 11L))
      val probe = kind.pairs(rowsOf(0L, partners, _ + 101L) ++ rowsOf(4L, partners, _ + 201L))
      val memory = join(build, probe)
      withConf(literal(copies)) { dir =>
        val matches = ordered(triples(join(build, probe)))
        matches shouldBe ordered(triples(memory))
        matches.count { case (key, _, _) => key == 0L } shouldBe copies * partners
        matches.count { case (key, _, _) => key == 4L } shouldBe copies * partners
        spill.filesWrittenForTest shouldBe 2L
        spill.openTablesForTest shouldBe 1
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"null ${kind.name} keys" should "be dropped and never match key 0" in {
      val buildRows =
        (0 until half).map(row => (Some(0L), Some(row.toLong))) ++
          (0 until half).map(row => (Some(4L), Some(1000L + row))) ++
          Seq((None, Some(777L)), (None, Some(0L)))
      val probeRows =
        Seq((Some(0L), Some(7L)), (Some(0L), Some(9L)), (Some(4L), Some(8L)), (None, Some(888L)))
      val build = kind.nullablePairs(buildRows)
      val probe = kind.nullablePairs(probeRows)
      val memory = join(build, probe)
      val expected =
        (0 until half).flatMap(row =>
          Seq((0L, Some(row.toLong), Some(7L)), (0L, Some(row.toLong), Some(9L))),
        ) ++
          (0 until half).map(row => (4L, Some(1000L + row), Some(8L)))
      withConf(literal(half)) { dir =>
        val matches = ordered(triples(join(build, probe)))
        matches shouldBe ordered(expected)
        matches shouldBe ordered(triples(memory))
        matches.map(_._2) should not contain Some(777L)
        matches.map(_._3) should not contain Some(888L)
        spill.filesWrittenForTest shouldBe 2L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"an empty ${kind.name} probe bucket" should "write no file when its build is over budget" in {
      val build = kind.pairs(rowsOf(0L, half * 2, _.toLong))
      val probe = kind.pairs(Seq((1L, 7L)))
      val memory = join(build, probe)
      withConf(literal(half)) { dir =>
        val spilled = join(build, probe)
        spilled.map(_.length) shouldBe Seq(0, 0, 0, 0)
        triples(spilled) shouldBe triples(memory)
        spill.filesWrittenForTest shouldBe 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"a negative ${kind.name} hash" should "split on the parent quotient" in {
      // The key hashes to -1, so it shares a parent bucket with key 3 and splits on the quotient.
      kind.hash(kind.negativeKey) shouldBe -1
      kind.hash(3L) shouldBe 3
      Math.floorMod(-1, width) shouldBe Math.floorMod(3, width)
      Math.floorMod(Math.floorDiv(-1, width), 2) should not equal Math.floorMod(
        Math.floorDiv(3, width),
        2,
      )
      val build =
        kind.pairs(rowsOf(kind.negativeKey, half, _.toLong) ++ rowsOf(3L, half, 1000L + _))
      val probe = kind.pairs(Seq((kind.negativeKey, 7L), (3L, 8L)))
      val memory = join(build, probe)
      withConf(literal(half)) { dir =>
        val spilled = join(build, probe)
        spilled.map(_.length) shouldBe memory.map(_.length)
        ordered(triples(spilled)) shouldBe ordered(triples(memory))
        spill.filesWrittenForTest shouldBe 2L
        spill.openTablesForTest shouldBe 1
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"a ${kind.name} probe failure" should "delete the spill files before it returns" in {
      withConf(literal(half)) { dir =>
        spill.armProbeFailure()
        val caught = intercept[IllegalStateException](join(fourHot, fourProbe))
        caught.getMessage shouldBe spill.probeFailed
        spill.filesWrittenForTest should be > 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }
  }

  "a duplicate-heavy int bucket" should "still refuse when the row-count estimate exceeds the budget" in {
    val rows = 8000
    val budget = IntKind.literal(rows) - 1L
    HashJoin.retainedAt(rows, HashJoin.InitialBuildSlots) should be < budget
    withSpill(IntKind, enabled = true, budget) { dir =>
      val caught = intercept[IllegalStateException] {
        IntKind.join(IntKind.pairs(rowsOf(0L, rows, _.toLong)), IntKind.pairs(Seq((0L, 7L))))
      }
      caught.getMessage shouldBe
        s"shuffle-hash build piece retains about ${IntKind.literal(rows)} bytes for $rows rows, " +
        s"above the budget of $budget bytes"
      HashJoinSpill.filesWrittenForTest shouldBe 1L
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
    }
  }

  "a selected int build" should "spill the hot bucket and match the row oracle" in {
    val keys = Array.concat(Array.fill(half)(0), Array.fill(half)(4), Array(0, 99))
    val values =
      Array.concat(Array.tabulate(half)(identity), Array.tabulate(half)(1000 + _), Array(-1, 5))
    val selected =
      Selected(BatchCodec.intPairs(keys, values), Array.tabulate(half * 2)(identity), half * 2)
    val probe = BatchCodec.intPairs(Seq((0, 50), (4, 60), (99, 6)))
    val expected =
      (0 until half).map(row => (0L, Some(row.toLong), Some(50L))) ++
        (0 until half).map(row => (4L, Some(1000L + row), Some(60L)))
    withSpill(IntKind, enabled = true, IntKind.literal(half)) { dir =>
      val spilled = ColumnPipeline.innerJoin(
        JoinInput.Selected(Vector(selected)),
        JoinInput.Dense(Vector(probe)),
        numPartitions = width,
        parallelism = 2,
      )
      spilled.length shouldBe width
      ordered(spilled.flatMap(IntKind.triples)) shouldBe ordered(expected)
      HashJoinSpill.filesWrittenForTest shouldBe 2L
      HashJoinSpill.openTablesForTest shouldBe 1
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
    }
  }

  "a null long value" should "survive when the build bucket spills" in {
    val present = rowsOf(0L, half, _.toLong) ++ rowsOf(4L, half, 1000L + _)
    // The null shares key 0, so that piece is half + 1 rows; the parent holds both keys.
    val budget = LongKind.literal(half + 1)
    LongKind.literal(present.length + 1) should be > budget
    withSpill(LongKind, enabled = true, budget) { dir =>
      val left = DistCollection(
        present
          .map((key, value) => pair(longRef(key), longRef(value))) :+ pair(longRef(0L), absent),
        width,
      )
      val right =
        DistCollection(Seq(pair(longRef(0L), longRef(7L)), pair(longRef(4L), longRef(8L))), width)
      val joined = left.shuffleHashJoin(right)
      ColumnarPlanner.lower(joined.plan).map(_.shape) shouldBe Some(
        "LongHashJoin(Exchange(Scan), Exchange(Scan))",
      )
      TypedActs.tryRun(joined.plan).isDefined shouldBe true
      val collected = joined.collect().toList
      collected should contain theSameElementsAs rowPath(joined.collect().toList)
      collected should contain((0L, pair(absent, longRef(7L))))
      // tryRun and collect each spill that parent into two pieces.
      LongHashJoinSpill.filesWrittenForTest shouldBe 4L
      LongHashJoinSpill.openTablesForTest shouldBe 1
      Path.of(LongHashJoinSpill.lastDirectoryForTest) shouldBe dir
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
    }
  }

  private def withSpill(
      kind: Kind,
      enabled: Boolean,
      budget: Long,
      batchSize: Int = originalConf.columnarBatchSize,
      maxFiles: Int = SpillStore.DefaultMaxFiles,
  )(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory(s"scarlet-${kind.name}-hash-join-spill")
    kind.spill.resetForTest()
    ScarletConf.set(
      originalConf.copy(
        spillEnabled = enabled,
        spillBudgetBytes = budget,
        spillDirectory = dir.toString,
        spillMaxFiles = maxFiles,
        spillMaxBytes = SpillStore.DefaultMaxBytes,
        columnarBatchSize = batchSize,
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

object TestHashJoinSpill:

  val width = 4
  val half = 32

  type Triple = (Long, Option[Long], Option[Long])
  type Cell = (Option[Long], Option[Long])

  final case class Kind(
      name: String,
      spill: HashJoinSpillCore,
      estimate: Int => Long,
      /** `(rows, bytes)`: `rows * (2w + 5) + slots * (w + 4) + 256`, slots = `tableSize(rows)`. */
      bytes: Seq[(Int, Long)],
      /** The partition hash of a key; for small keys it is the key. */
      hash: Long => Int,
      negativeKey: Long,
      wideValue: Long,
      pairs: Seq[(Long, Long)] => Vector[ColumnBatch],
      nullablePairs: Seq[Cell] => Vector[ColumnBatch],
      triples: ColumnBatch => Seq[Triple],
      join: (Vector[ColumnBatch], Vector[ColumnBatch]) => Vector[ColumnBatch],
      rowJoin: (Seq[(Long, Long)], Seq[(Long, Long)]) => Seq[Triple],
  ):
    def literal(rows: Int): Long =
      bytes
        .collectFirst { case (at, value) if at == rows => value }
        .getOrElse(
          throw new IllegalArgumentException(s"no literal estimate for $rows rows"),
        )

  def rowsOf(key: Long, count: Int, valueAt: Int => Long): Seq[(Long, Long)] =
    Seq.tabulate(count)(row => (key, valueAt(row)))

  def ordered(rows: Seq[Triple]): Seq[Triple] =
    rows.sortBy { case (key, left, right) => (key, left, right) }

  /** Runs `body` on the row path. */
  def rowPath[A](body: => A): A =
    val saved = ScarletConf.get
    try
      ScarletConf.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      ScarletConf.set(saved)
      ScarletRuntime.get.shuffle.clear()

  private def column[C](batch: ColumnBatch, ordinal: Int)(pick: PartialFunction[Column, C]): C =
    batch.columns
      .lift(ordinal)
      .collect(pick)
      .getOrElse(
        throw new IllegalArgumentException(s"unexpected column at $ordinal: ${batch.columns}"),
      )

  private def joinedRows[K](rows: Seq[(K, (K, K))], widen: K => Long): Seq[Triple] =
    rows.map { case (key, (left, right)) => (widen(key), Some(widen(left)), Some(widen(right))) }

  /** 4-byte keys and values: 13 bytes per row, 8 per slot. */
  val IntKind: Kind = Kind(
    name = "int",
    spill = HashJoinSpill,
    estimate = HashJoin.retainedBuildBytes,
    bytes = Seq(
      1 -> 397L,
      4 -> 436L,
      8 -> 488L,
      31 -> 1171L,
      32 -> 1184L,
      33 -> 1709L,
      64 -> 2112L,
      65 -> 3149L,
      8000 -> 235328L,
    ),
    hash = _.toInt,
    negativeKey = -1L,
    wideValue = 0L,
    pairs =
      rows => Vector(BatchCodec.intPairs(rows.map((key, value) => (key.toInt, value.toInt)))),
    nullablePairs = rows =>
      Vector(
        NullableCodec.nullableIntPairs(
          rows.map((key, value) => (key.map(_.toInt), value.map(_.toInt))),
        ),
      ),
    triples = batch =>
      val keys = column(batch, 0) { case c: Int32Column => c }
      def cell(c: Int32Column, row: Int) = Option.when(c.isValid(row))(c.values(row).toLong)
      (0 until batch.length).map { row =>
        require(keys.isValid(row), "inner join emitted a null key")
        val left = column(batch, 1) { case c: Int32Column => c }
        val right = column(batch, 2) { case c: Int32Column => c }
        (keys.values(row).toLong, cell(left, row), cell(right, row))
      }
    ,
    join = (build, probe) =>
      ColumnPipeline.innerJoin(build, probe, width, 2, ScarletConf.get.columnarBatchSize),
    rowJoin = (build, probe) =>
      def ints(rows: Seq[(Long, Long)]) = rows.map((key, value) => (key.toInt, value.toInt))
      rowPath {
        joinedRows(
          DistCollection(ints(build), width)
            .join(DistCollection(ints(probe), width))
            .collect()
            .toSeq,
          _.toLong,
        )
      },
  )

  /** 8-byte keys and values: 21 bytes per row, 12 per slot. */
  val LongKind: Kind = Kind(
    name = "long",
    spill = LongHashJoinSpill,
    estimate = LongHashJoin.retainedBuildBytes,
    bytes = Seq(
      1 -> 469L,
      4 -> 532L,
      8 -> 616L,
      31 -> 1675L,
      32 -> 1696L,
      33 -> 2485L,
      64 -> 3136L,
      65 -> 4693L,
      8000 -> 364864L,
    ),
    hash = java.lang.Long.hashCode,
    /* `Long.hashCode` of this key is -1; a raw `floorMod` of the key would not share key 3's
     * bucket. */
    negativeKey = 4294967295L,
    wideValue = 1L << 40,
    pairs = rows => Vector(BatchCodec.longPairs(rows)),
    nullablePairs = rows =>
      Vector(
        new ColumnBatch(
          Vector(LogicalType.Int64, LogicalType.Int64),
          Vector(
            Int64Column.fromNullable(rows.map(_._1)),
            Int64Column.fromNullable(rows.map(_._2)),
          ),
          rows.size,
        ),
      ),
    triples = batch =>
      val keys = column(batch, 0) { case c: Int64Column => c }
      def cell(c: Int64Column, row: Int) = Option.when(c.isValid(row))(c.values(row))
      (0 until batch.length).map { row =>
        require(keys.isValid(row), "inner join emitted a null key")
        val left = column(batch, 1) { case c: Int64Column => c }
        val right = column(batch, 2) { case c: Int64Column => c }
        (keys.values(row), cell(left, row), cell(right, row))
      }
    ,
    join = (build, probe) =>
      ColumnPipeline.longInnerJoin(build, probe, width, 2, ScarletConf.get.columnarBatchSize),
    rowJoin = (build, probe) =>
      rowPath {
        joinedRows(
          DistCollection(build, width).join(DistCollection(probe, width)).collect().toSeq,
          identity,
        )
      },
  )

  val kinds: Seq[Kind] = Seq(IntKind, LongKind)

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  private def pair(key: java.lang.Long, value: java.lang.Long): (Long, Long) =
    Tuple2(key, value).asInstanceOf[(Long, Long)]

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def absent: java.lang.Long = null

  private def longRef(value: Long): java.lang.Long = java.lang.Long.valueOf(value)
