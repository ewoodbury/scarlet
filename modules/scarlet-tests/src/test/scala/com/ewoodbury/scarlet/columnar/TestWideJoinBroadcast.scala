package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

class TestWideJoinBroadcast extends AnyFlatSpec with Matchers:

  private val leftFields =
    Vector(ColumnField("key", ColumnKind.Int32), ColumnField("probe", ColumnKind.Int32))
  private val rightFields =
    Vector(ColumnField("key", ColumnKind.Int32), ColumnField("build", ColumnKind.Int32))

  private def batch(rows: Seq[(Option[Int], Option[Int])]): ColumnBatch =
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

  private def rowsOf(out: ColumnBatch): Seq[(Option[Int], Option[Int], Option[Int])] =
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

  it should "match the sequential result when probed in parallel" in {
    val build =
      batch(Seq((Some(1), Some(10)), (Some(1), Some(11)), (Some(2), Some(20)), (None, Some(99))))
    val probes = (0 until 8).map { at =>
      batch(Seq((Some(1), Some(100 + at)), (Some(2), Some(200 + at)), (Some(3), Some(300 + at))))
    }.toVector
    val parallel: WideJoin.BucketEval = (ids, worker) =>
      MorselScheduler.map(ids, 4)((_, id) => worker(id))
    val (_, sequential) = WideJoin.broadcast(probes, Seq(build), leftFields, rightFields, 0, 0)
    (0 until 5).foreach { _ =>
      val (_, out) =
        WideJoin.broadcast(probes, Seq(build), leftFields, rightFields, 0, 0, parallel)
      rowsOf(out).sorted shouldBe rowsOf(sequential).sorted
    }
    val (_, sequentialLeft) =
      WideJoin.broadcastLeft(probes, Seq(build), leftFields, rightFields, 0, 0)
    (0 until 5).foreach { _ =>
      val (_, out) =
        WideJoin.broadcastLeft(probes, Seq(build), leftFields, rightFields, 0, 0, parallel)
      rowsOf(out).sorted shouldBe rowsOf(sequentialLeft).sorted
    }
  }

  "broadcast" should "probe many batches against duplicate build keys, skipping null keys" in {
    val build =
      batch(Seq((Some(1), Some(10)), (Some(1), Some(11)), (Some(2), Some(20)), (None, Some(99))))
    val probes = Seq(
      batch(Seq((Some(1), Some(100)), (Some(3), Some(30)))),
      batch(Seq((Some(2), Some(200)), (None, Some(50)))),
      batch(Seq((Some(1), Some(101)))),
    )
    val (_, out) = WideJoin.broadcast(probes, Seq(build), leftFields, rightFields, 0, 0)
    rowsOf(out).sorted shouldBe Seq(
      (Some(1), Some(100), Some(10)),
      (Some(1), Some(100), Some(11)),
      (Some(1), Some(101), Some(10)),
      (Some(1), Some(101), Some(11)),
      (Some(2), Some(200), Some(20)),
    ).sorted
  }

  it should "return no rows for an empty build side" in {
    val (_, out) =
      WideJoin.broadcast(
        Seq(batch(Seq((Some(1), Some(100))))),
        Seq(batch(Seq.empty)),
        leftFields,
        rightFields,
        0,
        0,
      )
    out.length shouldBe 0
  }

  "broadcast" should "reject unsupported key kinds even when a side is empty" in {
    val unsupported = Vector(ColumnKind.Utf8, ColumnKind.Float64, ColumnKind.Float32, ColumnKind.Bool)
    unsupported.foreach { kind =>
      val fields = Vector(ColumnField("key", kind), ColumnField("value", ColumnKind.Int32))
      a[IllegalArgumentException] should be thrownBy {
        WideJoin.broadcast(Seq.empty, Seq.empty, fields, fields, 0, 0)
      }
    }
  }

  "broadcastLeft" should "keep unmatched probes with an absent build value" in {
    val build = batch(Seq((Some(1), Some(10)), (Some(1), Some(11))))
    val probes = Seq(
      batch(Seq((Some(1), Some(100)), (Some(3), Some(30)))),
      batch(Seq((None, Some(50)), (Some(2), Some(200)))),
    )
    val (_, out) = WideJoin.broadcastLeft(probes, Seq(build), leftFields, rightFields, 0, 0)
    rowsOf(out).sorted shouldBe Seq(
      (Some(1), Some(100), Some(10)),
      (Some(1), Some(100), Some(11)),
      (Some(3), Some(30), None),
      (None, Some(50), None),
      (Some(2), Some(200), None),
    ).sorted
  }

  "hashLeft with spill" should "keep null probe keys with an absent build value" in {
    val build = batch(Seq((Some(1), Some(10)), (Some(1), Some(11))))
    val probes = Seq(
      batch(Seq((Some(1), Some(100)), (Some(3), Some(30)))),
      batch(Seq((None, Some(50)), (Some(2), Some(200)))),
    )
    val (_, out) = WideJoin.hashLeft(
      probes,
      Seq(build),
      leftFields,
      rightFields,
      0,
      0,
      2,
      EngineConfig.get.copy(spillEnabled = true),
    )
    out.flatMap(rowsOf).sorted shouldBe Seq(
      (Some(1), Some(100), Some(10)),
      (Some(1), Some(100), Some(11)),
      (Some(3), Some(30), None),
      (None, Some(50), None),
      (Some(2), Some(200), None),
    ).sorted
  }

  "hashLeft with spill and all-valid probe keys" should "return the same rows as without spill" in {
    val build = batch(Seq((Some(1), Some(10)), (Some(1), Some(11))))
    val probes = Seq(
      batch(Seq((Some(1), Some(100)), (Some(3), Some(30)))),
      batch(Seq((Some(5), Some(50)), (Some(2), Some(200)))),
    )
    val expected = Seq(
      (Some(1), Some(100), Some(10)),
      (Some(1), Some(100), Some(11)),
      (Some(3), Some(30), None),
      (Some(5), Some(50), None),
      (Some(2), Some(200), None),
    ).sorted
    val (_, spilled) = WideJoin.hashLeft(
      probes,
      Seq(build),
      leftFields,
      rightFields,
      0,
      0,
      2,
      EngineConfig.get.copy(spillEnabled = true),
    )
    val (_, direct) = WideJoin.hashLeft(
      probes,
      Seq(build),
      leftFields,
      rightFields,
      0,
      0,
      2,
      EngineConfig.get,
    )
    spilled.flatMap(rowsOf).sorted shouldBe expected
    direct.flatMap(rowsOf).sorted shouldBe expected
  }

  "hashLeft" should "keep null probe keys with an absent build value" in {
    val build = batch(Seq((Some(1), Some(10)), (Some(1), Some(11))))
    val probes = Seq(
      batch(Seq((Some(1), Some(100)), (Some(3), Some(30)))),
      batch(Seq((None, Some(50)), (Some(2), Some(200)))),
    )
    val (_, out) = WideJoin.hashLeft(
      probes,
      Seq(build),
      leftFields,
      rightFields,
      0,
      0,
      2,
      EngineConfig.get,
    )
    out.flatMap(rowsOf).sorted shouldBe Seq(
      (Some(1), Some(100), Some(10)),
      (Some(1), Some(100), Some(11)),
      (Some(3), Some(30), None),
      (None, Some(50), None),
      (Some(2), Some(200), None),
    ).sorted
  }
