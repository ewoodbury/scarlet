package com.ewoodbury.scarlet.columnar

import java.util.concurrent.{Executors, Future}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

class TestWideJoinShared extends AnyFlatSpec with Matchers:

  private val intLeft =
    Vector(ColumnField("key", ColumnKind.Int32), ColumnField("probe", ColumnKind.Int32))
  private val intRight =
    Vector(ColumnField("key", ColumnKind.Int32), ColumnField("build", ColumnKind.Int32))

  private def intBatch(rows: Seq[(Option[Int], Option[Int])]): ColumnBatch =
    val keys = new Array[Int](rows.length)
    val values = new Array[Int](rows.length)
    val keyWords = Validity.allocate(rows.length)
    val valueWords = Validity.allocate(rows.length)
    rows.zipWithIndex.foreach { (row, index) =>
      row._1.foreach { value =>
        keys(index) = value; Validity.setBit(keyWords, index)
      }
      row._2.foreach { value =>
        values(index) = value; Validity.setBit(valueWords, index)
      }
    }
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(
        Int32Column.of(keys, Validity.fromWords(keyWords, rows.length), rows.length),
        Int32Column.of(values, Validity.fromWords(valueWords, rows.length), rows.length),
      ),
      rows.length,
    )

  private def longBatch(rows: Seq[(Option[Long], Option[Long])]): ColumnBatch =
    val keys = new Array[Long](rows.length)
    val values = new Array[Long](rows.length)
    val keyWords = Validity.allocate(rows.length)
    val valueWords = Validity.allocate(rows.length)
    rows.zipWithIndex.foreach { (row, index) =>
      row._1.foreach { value =>
        keys(index) = value; Validity.setBit(keyWords, index)
      }
      row._2.foreach { value =>
        values(index) = value; Validity.setBit(valueWords, index)
      }
    }
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(
        Int64Column.of(keys, Validity.fromWords(keyWords, rows.length), rows.length),
        Int64Column.of(values, Validity.fromWords(valueWords, rows.length), rows.length),
      ),
      rows.length,
    )

  private def intRows(out: ColumnBatch): Seq[(Option[Int], Option[Int], Option[Int])] =
    val (key, probe, build) = out.columns match
      case Seq(key: Int32Column, probe: Int32Column, build: Int32Column) => (key, probe, build)
      case other => throw new IllegalStateException(s"unexpected output columns: $other")
    (0 until out.length).map { row =>
      (
        Option.when(key.validity.isValid(row))(key.values(row)),
        Option.when(probe.validity.isValid(row))(probe.values(row)),
        Option.when(build.validity.isValid(row))(build.values(row)),
      )
    }

  private def longRows(out: ColumnBatch): Seq[(Option[Long], Option[Long], Option[Long])] =
    val (key, probe, build) = out.columns match
      case Seq(key: Int64Column, probe: Int64Column, build: Int64Column) => (key, probe, build)
      case other => throw new IllegalStateException(s"unexpected output columns: $other")
    (0 until out.length).map { row =>
      (
        Option.when(key.validity.isValid(row))(key.values(row)),
        Option.when(probe.validity.isValid(row))(probe.values(row)),
        Option.when(build.validity.isValid(row))(build.values(row)),
      )
    }

  /** Runs each probe on its own thread and returns results in id order. */
  private def parallelEval(ids: Vector[Int], fn: Int => ColumnBatch): Vector[ColumnBatch] =
    val pool = Executors.newFixedThreadPool(math.max(ids.length, 1))
    try
      val futures: Vector[Future[ColumnBatch]] = ids.map(id => pool.submit(() => fn(id)))
      futures.map(_.get())
    finally pool.shutdown()

  private def allRows(batches: Vector[ColumnBatch]): Seq[(Option[Int], Option[Int], Option[Int])] =
    batches.flatMap(intRows)

  "shared" should "probe many batches against duplicate build keys, skipping null keys" in {
    val build = intBatch(
      Seq((Some(1), Some(10)), (Some(1), Some(11)), (Some(2), Some(20)), (None, Some(99))),
    )
    val probes = Seq(
      intBatch(Seq((Some(1), Some(100)), (Some(3), Some(30)))),
      intBatch(Seq((Some(2), Some(200)), (None, Some(50)))),
      intBatch(Seq((Some(1), Some(101)))),
    )
    val (_, out) = SharedHashJoin.shared(
      probes,
      Seq(build),
      intLeft,
      intRight,
      0,
      0,
      4,
      EngineConfig.get,
    )
    allRows(out).sorted shouldBe Seq(
      (Some(1), Some(100), Some(10)),
      (Some(1), Some(100), Some(11)),
      (Some(1), Some(101), Some(10)),
      (Some(1), Some(101), Some(11)),
      (Some(2), Some(200), Some(20)),
    ).sorted
  }

  it should "slice one large probe batch into row ranges across partitions" in {
    val build = intBatch((0 until 10).map(key => (Some(key), Some(key * 10))))
    val probe = intBatch((0 until 5000).map(row => (Some(row % 10), Some(row))))
    val (_, out) = SharedHashJoin.shared(
      Seq(probe),
      Seq(build),
      intLeft,
      intRight,
      0,
      0,
      4,
      EngineConfig.get,
      parallelEval,
    )
    out.length shouldBe 4
    allRows(out).sorted shouldBe (0 until 5000)
      .map(row => (Some(row % 10), Some(row), Some((row % 10) * 10)))
      .sorted
  }

  it should "match the partitioned hash join multiset under a parallel probe" in {
    val build = intBatch(
      Seq((Some(1), Some(10)), (Some(2), Some(20)), (Some(2), Some(21)), (Some(4), Some(40))),
    )
    val probes = (0 until 8).map { morsel =>
      intBatch(
        Seq(
          (Some((morsel % 4) + 1), Some(morsel * 100)),
          (Some(9), Some(morsel * 100 + 1)),
          (None, Some(morsel * 100 + 2)),
        ),
      )
    }
    val (_, sharedOut) = SharedHashJoin.shared(
      probes,
      Seq(build),
      intLeft,
      intRight,
      0,
      0,
      4,
      EngineConfig.get,
      parallelEval,
    )
    val (_, hashedOut) = WideJoin.hash(
      probes,
      Seq(build),
      intLeft,
      intRight,
      0,
      0,
      4,
      EngineConfig.get,
    )
    allRows(sharedOut).sorted shouldBe allRows(hashedOut).sorted
  }

  it should "return no rows for an empty build side or empty probes" in {
    val (_, emptyBuild) = SharedHashJoin.shared(
      Seq(intBatch(Seq((Some(1), Some(100))))),
      Seq(intBatch(Seq.empty)),
      intLeft,
      intRight,
      0,
      0,
      2,
      EngineConfig.get,
    )
    emptyBuild.forall(_.length == 0) shouldBe true
    val (_, emptyProbes) = SharedHashJoin.shared(
      Seq(intBatch(Seq.empty)),
      Seq(intBatch(Seq((Some(1), Some(10))))),
      intLeft,
      intRight,
      0,
      0,
      2,
      EngineConfig.get,
    )
    emptyProbes.forall(_.length == 0) shouldBe true
  }

  it should "probe long keys, including duplicates and nulls" in {
    val longLeft =
      Vector(ColumnField("key", ColumnKind.Int64), ColumnField("probe", ColumnKind.Int64))
    val longRight =
      Vector(ColumnField("key", ColumnKind.Int64), ColumnField("build", ColumnKind.Int64))
    val build = longBatch(Seq((Some(1L), Some(10L)), (Some(1L), Some(11L)), (None, Some(99L))))
    val probes = Seq(
      longBatch(Seq((Some(1L), Some(100L)), (Some(2L), Some(200L)))),
      longBatch(Seq((None, Some(50L)), (Some(1L), Some(101L)))),
    )
    val (_, out) =
      SharedHashJoin.shared(probes, Seq(build), longLeft, longRight, 0, 0, 2, EngineConfig.get)
    out.flatMap(longRows).sorted shouldBe Seq(
      (Some(1L), Some(100L), Some(10L)),
      (Some(1L), Some(100L), Some(11L)),
      (Some(1L), Some(101L), Some(10L)),
      (Some(1L), Some(101L), Some(11L)),
    ).sorted
  }
