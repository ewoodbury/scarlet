package com.ewoodbury.scarlet.columnar

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.ScarletConf

/**
 * Int and long `reduceByKey` spill (sum), one table row per kind. Each kind's retained-bytes
 * estimate is a literal byte count, never the estimate under test. The string kind has its own
 * suite.
 */
class TestHashReduceSpill extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  import TestHashReduceSpill.*

  private val originalConf = ScarletConf.get

  /** 32 keys, each contributed by both passes, so the one-partition bucket has 64 rows. */
  private val twoPassRows = 64

  override def afterEach(): Unit =
    ScarletConf.set(originalConf)
    kinds.foreach(_.spill.resetForTest())

  kinds.foreach { kind =>
    import kind.spill

    def reduce(batches: Vector[ColumnBatch], partitions: Int = 1, parallelism: Int = 2) =
      val result = kind.reduce(batches, partitions, parallelism, 1)
      result.length shouldBe partitions
      result

    def twoPasses: Vector[ColumnBatch] =
      val firsts = (0 until 32).map(key => Some(key.toLong) -> Some(key.toLong + 1L))
      val seconds = (0 until 32).map(key => Some(key.toLong) -> Some(1L))
      Vector(kind.pairs(firsts), kind.pairs(seconds))

    def present(rows: Seq[(Long, Long)]): ColumnBatch =
      kind.pairs(rows.map((key, value) => Some(key) -> Some(value)))

    /** Every key present and distinct. A clear value bit is `None`. */
    def nullableGroups(batches: Vector[ColumnBatch]): Map[Long, Option[Long]] =
      val cells = batches.flatMap(kind.cells)
      cells.foreach((key, _) => key should not be None)
      val pairs = cells.map((key, value) => key.getOrElse(fail("null key")) -> value)
      pairs.map(_._1) shouldBe pairs.map(_._1).distinct
      pairs.toMap

    def groups(batches: Vector[ColumnBatch]): Map[Long, Long] =
      nullableGroups(batches).map((key, value) => key -> value.getOrElse(fail(s"null at $key")))

    def withConf(budget: Long, maxFiles: Int = SpillStore.DefaultMaxFiles)(
        body: Path => Unit,
    ): Unit = withSpill(kind, enabled = true, budget, maxFiles)(body)

    s"${kind.name} retained bytes" should "be the literal table bytes and zero for an empty bucket" in {
      spill.retainedBytes(0) shouldBe 0L
      spill.retainedBytes(-1) shouldBe 0L
      kind.bytes.foreach { (rows, bytes) =>
        withClue(s"rows=$rows: ")(spill.retainedBytes(rows) shouldBe bytes)
      }
    }

    s"a ${kind.name} bucket at the budget" should "reduce in memory and write no spill files" in {
      val memory = reduce(twoPasses)
      withConf(kind.literal(twoPassRows)) { dir =>
        val reduced = reduce(twoPasses)
        groups(reduced) shouldBe groups(memory)
        reduced.map(kind.payload) shouldBe memory.map(kind.payload)
        reduced.length shouldBe 1
        spill.filesWrittenForTest shouldBe 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"a ${kind.name} bucket over a tiny budget" should "spill and match the in-memory group map" in {
      val memory = reduce(twoPasses)
      withConf(1L) { dir =>
        val spilled = reduce(twoPasses)
        groups(spilled) shouldBe groups(memory)
        groups(spilled) shouldBe (0 until 32).map(key => key.toLong -> (key.toLong + 2L)).toMap
        spill.filesWrittenForTest should be > 0L
        Path.of(spill.lastDirectoryForTest) shouldBe dir
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    // The partial combine runs per batch, and the spill fold re-reduces those partials, so both
    // sides of the path see the null rules: a null key drops, a lone null value stays null, two
    // nulls combine to a present 0, and a null plus a value is the value.
    NullCases.foreach { (batches, expected) =>
      it should s"apply the null rules to ${expected.keys.toSeq.sorted.mkString(",")}" in {
        val input = batches.map(kind.pairs)
        val memory = reduce(input)
        withConf(1L) { dir =>
          val spilled = reduce(input)
          nullableGroups(spilled) shouldBe nullableGroups(memory)
          nullableGroups(spilled) shouldBe expected
          SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
        }
      }
    }

    s"negative ${kind.name} keys" should "land in a floorMod bucket after a spill" in {
      val min = kind.minKey
      val batches = Vector(
        present(Seq((min, 2L), (-1L, 5L), (-4L, 1L), (3L, 9L))),
        present(Seq((min, 3L), (-1L, 7L), (0L, 4L), (-4L, 2L))),
      )
      val memory = reduce(batches, partitions = 4, parallelism = 4)
      withConf(1L) { dir =>
        val spilled = reduce(batches, partitions = 4, parallelism = 4)
        spilled.length shouldBe 4
        groups(spilled) shouldBe groups(memory)
        groups(spilled) shouldBe Map(min -> 5L, -1L -> 12L, -4L -> 3L, 3L -> 9L, 0L -> 4L)
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"an empty ${kind.name} input" should "return one empty batch per partition and write nothing" in {
      withConf(1L) { dir =>
        reduce(Vector.empty, partitions = 4).map(_.length) shouldBe Seq(0, 0, 0, 0)
        spill.filesWrittenForTest shouldBe 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"${kind.name} spill files" should "be gone after a successful merge and after a failed one" in {
      withConf(1L) { dir =>
        groups(reduce(twoPasses)).size shouldBe 32
        spill.filesWrittenForTest should be > 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
      withConf(1L) { dir =>
        spill.armMergeFailure()
        val caught = intercept[IllegalStateException](reduce(twoPasses))
        caught.getMessage shouldBe spill.MergeFailed
        spill.filesWrittenForTest should be > 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"${kind.name} spill disabled" should "ignore a tiny budget and match the in-memory bytes" in {
      val memory = reduce(twoPasses)
      withSpill(kind, enabled = false, budget = 1L) { dir =>
        reduce(twoPasses).map(kind.payload) shouldBe memory.map(kind.payload)
        spill.filesWrittenForTest shouldBe 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"a ${kind.name} bucket with more morsels than the file cap" should "spill one file at a time" in {
      val rows = 4000
      val bucket = present((0 until rows).map(row => (row % 64).toLong -> row.toLong))
      val cap = 4
      withConf(1L, maxFiles = cap) { dir =>
        val reduced = kind.finish(bucket, 1, 16, ScarletConf.get)
        groups(Vector(reduced)).size shouldBe 64
        spill.filesWrittenForTest should be > cap.toLong
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"a ${kind.name} spill write that exceeds the byte cap" should "leave no file behind" in {
      withSpill(kind, enabled = true, budget = 1L, maxBytes = 16L) { dir =>
        an[IllegalStateException] should be thrownBy reduce(twoPasses)
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }
  }

  private def withSpill(
      kind: Kind,
      enabled: Boolean,
      budget: Long,
      maxFiles: Int = SpillStore.DefaultMaxFiles,
      maxBytes: Long = SpillStore.DefaultMaxBytes,
  )(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory(s"scarlet-${kind.name}-reduce-spill")
    kind.spill.resetForTest()
    ScarletConf.set(
      originalConf.copy(
        spillEnabled = enabled,
        spillBudgetBytes = budget,
        spillDirectory = dir.toString,
        spillMaxFiles = maxFiles,
        spillMaxBytes = maxBytes,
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

object TestHashReduceSpill:

  type Cell = (Option[Long], Option[Long])

  /** Two batches each, and the expected nullable groups after a sum. */
  val NullCases: Seq[(Vector[Seq[Cell]], Map[Long, Option[Long]])] = Seq(
    Vector(
      Seq((None, Some(4L)), (Some(7L), None), (Some(8L), Some(1L)), (Some(0L), None)),
      Seq((Some(7L), None), (Some(8L), Some(2L))),
    ) -> Map(0L -> None, 7L -> Some(0L), 8L -> Some(3L)),
    Vector(
      Seq((Some(2L), None), (Some(5L), Some(9L)), (None, Some(4L)), (Some(4L), None)),
      Seq((Some(5L), None), (Some(4L), None)),
    ) -> Map(2L -> None, 4L -> Some(0L), 5L -> Some(9L)),
  )

  final case class Kind(
      name: String,
      spill: PairReduceSpill[?],
      /** `(rows, bytes)`: `rows * (2w + 1) + slots * (2w + 5)`, slots = `tableSize(rows)`. */
      bytes: Seq[(Int, Long)],
      minKey: Long,
      pairs: Seq[Cell] => ColumnBatch,
      cells: ColumnBatch => Seq[Cell],
      /** Key values, value values, and both validity-word arrays. */
      payload: ColumnBatch => (Seq[Long], Seq[Long], Seq[Long], Seq[Long]),
      reduce: (Vector[ColumnBatch], Int, Int, Int) => Vector[ColumnBatch],
      finish: (ColumnBatch, Int, Int, ScarletConf) => ColumnBatch,
  ):
    def literal(rows: Int): Long =
      bytes
        .collectFirst { case (at, value) if at == rows => value }
        .getOrElse(
          throw new IllegalArgumentException(s"no literal estimate for $rows rows"),
        )

  private def column[C](batch: ColumnBatch, ordinal: Int)(pick: PartialFunction[Column, C]): C =
    batch.columns
      .lift(ordinal)
      .collect(pick)
      .getOrElse(
        throw new IllegalArgumentException(s"unexpected column at $ordinal: ${batch.columns}"),
      )

  private val intPlus: HashReduce.IntBinOp = (left, right) => left + right
  private val longPlus: LongHashReduce.LongBinOp = (left, right) => left + right

  /** Width 4: 9 bytes per row, 13 per slot. */
  val IntKind: Kind = Kind(
    name = "int",
    spill = HashReduceSpill,
    bytes = Seq(1 -> 217L, 3 -> 235L, 64 -> 2240L),
    minKey = Int.MinValue.toLong,
    pairs = rows =>
      if rows.forall((key, value) => key.isDefined && value.isDefined) then
        BatchCodec.intPairs(rows.collect { case (Some(key), Some(value)) =>
          (key.toInt, value.toInt)
        })
      else
        NullableCodec.nullableIntPairs(
          rows.map((key, value) => (key.map(_.toInt), value.map(_.toInt))),
        )
    ,
    cells = batch =>
      val keys = column(batch, 0) { case c: Int32Column => c }
      val values = column(batch, 1) { case c: Int32Column => c }
      (0 until batch.length).map { row =>
        def at(c: Int32Column) = Option.when(c.validity.isValid(row))(c.values(row).toLong)
        (at(keys), at(values))
      }
    ,
    payload = batch =>
      val keys = column(batch, 0) { case c: Int32Column => c }
      val values = column(batch, 1) { case c: Int32Column => c }
      (
        keys.values.iterator.take(keys.length).map(_.toLong).toSeq,
        values.values.iterator.take(values.length).map(_.toLong).toSeq,
        keys.validity.words.toSeq,
        values.validity.words.toSeq,
      )
    ,
    reduce = (batches, partitions, parallelism, batchSize) =>
      HashReduce.byKey(batches, partitions, parallelism, batchSize, intPlus),
    finish = (bucket, parallelism, batchSize, conf) =>
      HashReduceSpill.finish(bucket, parallelism, batchSize, conf, intPlus),
  )

  /** Width 8: 17 bytes per row, 21 per slot. */
  val LongKind: Kind = Kind(
    name = "long",
    spill = LongHashReduceSpill,
    bytes = Seq(1 -> 353L, 3 -> 387L, 64 -> 3776L),
    minKey = Long.MinValue,
    pairs = rows =>
      def col(cells: Seq[Option[Long]]) =
        if cells.forall(_.isDefined) then Int64Column(cells.flatten)
        else Int64Column.fromNullable(cells)
      new ColumnBatch(
        Vector(LogicalType.Int64, LogicalType.Int64),
        Vector(col(rows.map(_._1)), col(rows.map(_._2))),
        rows.length,
      )
    ,
    cells = batch =>
      val keys = column(batch, 0) { case c: Int64Column => c }
      val values = column(batch, 1) { case c: Int64Column => c }
      (0 until batch.length).map { row =>
        def at(c: Int64Column) = Option.when(c.isValid(row))(c.values(row))
        (at(keys), at(values))
      }
    ,
    payload = batch =>
      val keys = column(batch, 0) { case c: Int64Column => c }
      val values = column(batch, 1) { case c: Int64Column => c }
      (
        keys.values.iterator.take(keys.length).toSeq,
        values.values.iterator.take(values.length).toSeq,
        keys.validity.words.toSeq,
        values.validity.words.toSeq,
      )
    ,
    reduce = (batches, partitions, parallelism, batchSize) =>
      LongHashReduce.byKey(batches, partitions, parallelism, batchSize, longPlus),
    finish = (bucket, parallelism, batchSize, conf) =>
      LongHashReduceSpill.finish(bucket, parallelism, batchSize, conf, longPlus),
  )

  val kinds: Seq[Kind] = Seq(IntKind, LongKind)
