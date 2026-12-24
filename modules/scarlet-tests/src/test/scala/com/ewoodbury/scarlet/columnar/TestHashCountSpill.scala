package com.ewoodbury.scarlet.columnar
import java.nio.file.{Files, Path}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.execution.SpillSuiteSupport

/**
 * Int and long `countByKey` spill, one table row per kind. Counts are compared as maps. A budget
 * that holds eight rows and not nine is the boundary: a hot-key piece is sliced under it, and a
 * nine-key fold is not. Each kind's estimate is a literal byte count, never the estimate under
 * test. The string kind has its own suite.
 */
class TestHashCountSpill extends AnyFlatSpec with Matchers with SpillSuiteSupport:

  import TestHashCountSpill.*

  private val hotRows = spillingRows * hotCopies
  private val survivorRows = spillingRows * 2
  private val keptKey = 1L
  private val droppedKey = 99L

  override def afterEach(): Unit =
    EngineConfig.set(originalConf)
    kinds.foreach(_.spill.resetForTest())

  kinds.foreach { kind =>
    import kind.spill
    val tightBudget = kind.literal(fittingRows)

    def count(batches: Vector[ColumnBatch]): Vector[ColumnBatch] =
      val result = kind.core.byKey(batches, 1, 2, fittingRows)
      result.length shouldBe 1
      result

    def countSelected(selected: Vector[Selected]): Vector[ColumnBatch] =
      val result = kind.core.byKeySelected(selected, 1, 2, fittingRows)
      result.length shouldBe 1
      result

    def counts(batches: Vector[ColumnBatch]): Map[Long, Int] =
      val pairs = batches.flatMap(kind.decode)
      pairs.map(_._1) shouldBe pairs.map(_._1).distinct
      pairs.toMap

    def hotInput: Vector[ColumnBatch] =
      Vector.fill(spillingRows)(kind.pairs(Seq.fill(hotCopies)(kind.hotKey -> 1L)))

    def survivorInput: Vector[Selected] =
      Vector.fill(spillingRows) {
        val batch =
          kind.pairs(Seq(keptKey -> 1L, droppedKey -> 2L, keptKey -> 3L, droppedKey -> 4L))
        Selected(batch, Array(0, 2), 2)
      }

    def refusedOnly(refused: ClosedKernelRefusal, rows: Int, budget: Long, dir: Path): Unit =
      refused.rows shouldBe rows.toLong
      refused.bytes shouldBe kind.literal(rows)
      refused.budget shouldBe budget
      spill.filesWrittenForTest shouldBe 0L
      spill.lastDirectoryForTest shouldBe ""
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]

    def spilledInto(dir: Path): Unit =
      spill.filesWrittenForTest should be > 0L
      Path.of(spill.lastDirectoryForTest) shouldBe dir
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]

    def inMemory[A](rows: Int)(body: => A): A =
      withConf(kind, enabled = true, budget = kind.literal(rows)) { dir =>
        val result = body
        spill.filesWrittenForTest shouldBe 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
        result
      }

    s"the ${kind.name} estimate" should "charge the literal table bytes per row count" in {
      kind.core.inputRowBytes(0L) shouldBe 0L
      kind.bytes.foreach { (rows, bytes) =>
        withClue(s"rows=$rows: ")(kind.core.inputRowBytes(rows.toLong) shouldBe bytes)
      }
    }

    s"${kind.name} spill off" should "refuse an input whose estimate exceeds the budget and write no file" in {
      val batch = kind.pairs(Seq(1L -> 4L, 1L -> 5L, 2L -> 6L))
      val budget = kind.literal(3) - 1L
      withConf(kind, enabled = false, budget = budget) { dir =>
        refusedOnly(the[ClosedKernelRefusal] thrownBy count(Vector(batch)), 3, budget, dir)
      }
    }

    s"${kind.name} spill on at budget 1" should "refuse a non-empty input and leave no file" in {
      withConf(kind, enabled = true, budget = 1L) { dir =>
        val dense = the[ClosedKernelRefusal] thrownBy count(Vector(kind.pairs(Seq(4L -> 1L))))
        dense.rows shouldBe 1L
        dense.budget shouldBe 1L
        dense.bytes shouldBe kind.literal(1)
        val selected = Selected(kind.pairs(Seq(4L -> 1L, 5L -> 2L)), Array(1), 1)
        val indexed = the[ClosedKernelRefusal] thrownBy countSelected(Vector(selected))
        indexed.rows shouldBe 1L
        indexed.budget shouldBe 1L
        spill.filesWrittenForTest shouldBe 0L
        spill.lastDirectoryForTest shouldBe ""
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }

    s"an empty ${kind.name} input" should "succeed at budget 0 and write nothing" in {
      List(false, true).foreach { enabled =>
        withConf(kind, enabled, budget = 0L) { dir =>
          kind.core.byKey(Vector.empty, 4, 1, 8).map(_.length) shouldBe Seq(0, 0, 0, 0)
          kind.core.byKeySelected(Vector.empty, 4, 1, 8).map(_.length) shouldBe Seq(0, 0, 0, 0)
          spill.filesWrittenForTest shouldBe 0L
          SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
        }
      }
    }

    s"one hot ${kind.name} key" should "spill over the budget and match the in-memory count" in {
      val memory = inMemory(hotRows)(counts(count(hotInput)))
      memory shouldBe Map(kind.hotKey -> hotRows)
      withConf(kind, enabled = true, budget = tightBudget) { dir =>
        counts(count(hotInput)) shouldBe memory
        spilledInto(dir)
      }
    }

    it should "refuse that hot key when spill is off at the tight budget" in {
      // Spill off no longer charges the whole input up front: the nine one-row partials merge
      // and exchange into one bucket whose nine rows are over the eight-row budget, and the
      // fold refuses that bucket before a table is allocated. No file is written.
      withConf(kind, enabled = false, budget = tightBudget) { dir =>
        refusedOnly(
          the[ClosedKernelRefusal] thrownBy count(hotInput),
          spillingRows,
          tightBudget,
          dir,
        )
      }
    }

    s"distinct ${kind.name} keys" should "refuse a fold that still does not fit and leave no file" in {
      val input = Vector.tabulate(spillingRows)(key => kind.pairs(Seq(key.toLong -> 0L)))
      val memory = inMemory(spillingRows)(counts(count(input)))
      memory shouldBe (0 until spillingRows).map(key => key.toLong -> 1).toMap
      withConf(kind, enabled = true, budget = tightBudget) { dir =>
        val refused = the[ClosedKernelRefusal] thrownBy count(input)
        refused.rows shouldBe spillingRows.toLong
        refused.bytes shouldBe kind.literal(spillingRows)
        refused.budget shouldBe tightBudget
        spilledInto(dir)
      }
    }

    s"a ${kind.name} survivor index" should "spill kept rows and ignore dropped rows" in {
      val memory = inMemory(survivorRows)(counts(countSelected(survivorInput)))
      memory shouldBe Map(keptKey -> survivorRows)
      withConf(kind, enabled = true, budget = tightBudget) { dir =>
        counts(countSelected(survivorInput)) shouldBe memory
        spilledInto(dir)
      }
      withConf(kind, enabled = false, budget = tightBudget) { dir =>
        // The same move: the survivor partials merge into one nine-row bucket over the budget.
        val refused = the[ClosedKernelRefusal] thrownBy countSelected(survivorInput)
        refusedOnly(refused, spillingRows, tightBudget, dir)
      }
    }
  }

  private def withConf[A](kind: Kind, enabled: Boolean, budget: Long)(body: Path => A): A =
    val dir = Files.createTempDirectory(s"scarlet-${kind.name}-count-spill")
    kind.spill.resetForTest()
    EngineConfig.set(
      originalConf.copy(
        spillEnabled = enabled,
        spillBudgetBytes = budget,
        spillDirectory = dir.toString,
        spillMaxFiles = SpillStore.DefaultMaxFiles,
        spillMaxBytes = SpillStore.DefaultMaxBytes,
      ),
    )
    try body(dir)
    finally
      EngineConfig.set(originalConf)
      kind.spill.resetForTest()
      SpillStore.listForTest(dir).foreach { path =>
        val _ = Files.deleteIfExists(path)
      }
      val _ = Files.deleteIfExists(dir)

object TestHashCountSpill:

  final case class Kind(
      name: String,
      core: HashCountCore,
      spill: HashCountSpillCore,
      /** `(rows, bytes)`: `rows * (key + 1) + slots * (key + 9)`, slots = `tableSize(rows)`. */
      bytes: Seq[(Int, Long)],
      hotKey: Long,
      pairs: Seq[(Long, Long)] => ColumnBatch,
      decode: ColumnBatch => Seq[(Long, Int)],
  ):
    def literal(rows: Int): Long =
      bytes
        .collectFirst { case (at, value) if at == rows => value }
        .getOrElse(
          throw new IllegalArgumentException(s"no literal estimate for $rows rows"),
        )

  /** 4-byte keys: 5 bytes per row, 13 per slot. */
  val IntKind: Kind = Kind(
    name = "int",
    core = HashCount,
    spill = HashCountSpill,
    bytes = Seq(1 -> 213L, 3 -> 223L, 8 -> 248L, 9 -> 461L, 18 -> 922L, 36 -> 1844L),
    hotKey = Int.MinValue.toLong,
    pairs = rows => BatchCodec.intPairs(rows.map((key, value) => (key.toInt, value.toInt))),
    decode = batch => BatchCodec.decodeIntPairs(batch).map((key, count) => (key.toLong, count)),
  )

  /** 8-byte keys: 9 bytes per row, 17 per slot. */
  val LongKind: Kind = Kind(
    name = "long",
    core = LongHashCount,
    spill = LongHashCountSpill,
    bytes = Seq(1 -> 281L, 3 -> 299L, 8 -> 344L, 9 -> 625L, 18 -> 1250L, 36 -> 2500L),
    hotKey = Long.MinValue,
    pairs = rows => BatchCodec.longPairs(rows),
    decode = batch => BatchCodec.decodeLongCounts(batch),
  )

  val kinds: Seq[Kind] = Seq(IntKind, LongKind)
