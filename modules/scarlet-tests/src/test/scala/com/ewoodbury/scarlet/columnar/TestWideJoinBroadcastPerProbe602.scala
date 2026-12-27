package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/** `WideJoin.broadcastBatches` / `broadcastLeftBatches` emit one output batch per probe batch. */
class TestWideJoinBroadcastPerProbe602 extends AnyFlatSpec with Matchers:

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

  private val build =
    batch(Seq((Some(1), Some(10)), (Some(1), Some(11)), (Some(2), Some(20)), (None, Some(99))))

  "broadcastBatches" should "return one batch per probe batch with the same rows as broadcast" in {
    val probes = Seq(
      batch(Seq((Some(1), Some(100)), (Some(3), Some(30)))),
      batch(Seq((Some(2), Some(200)), (None, Some(50)))),
      batch(Seq((Some(1), Some(101)))),
      batch(Seq.empty),
    )
    val (fields, batches) =
      WideJoin.broadcastBatches(probes, Seq(build), leftFields, rightFields, 0, 0)
    fields shouldBe Vector(
      ColumnField("key", ColumnKind.Int32),
      ColumnField("probe", ColumnKind.Int32),
      ColumnField("build", ColumnKind.Int32),
    )
    batches.length shouldBe probes.length
    batches.map(_.length) shouldBe Vector(2, 1, 2, 0)
    batches.flatMap(rowsOf).sorted shouldBe Seq(
      (Some(1), Some(100), Some(10)),
      (Some(1), Some(100), Some(11)),
      (Some(2), Some(200), Some(20)),
      (Some(1), Some(101), Some(10)),
      (Some(1), Some(101), Some(11)),
    ).sorted
    val (_, single) = WideJoin.broadcast(probes, Seq(build), leftFields, rightFields, 0, 0)
    batches.flatMap(rowsOf).sorted shouldBe rowsOf(single).sorted
  }

  "broadcastBatches" should "return one empty batch for no probe batches and for an empty build" in {
    val (_, noProbes) =
      WideJoin.broadcastBatches(Seq.empty, Seq(build), leftFields, rightFields, 0, 0)
    noProbes.map(_.length) shouldBe Vector(0)
    val (_, emptyBuild) =
      WideJoin.broadcastBatches(
        Seq(batch(Seq((Some(1), Some(100))))),
        Seq(batch(Seq.empty)),
        leftFields,
        rightFields,
        0,
        0,
      )
    emptyBuild.map(_.length) shouldBe Vector(0)
  }

  "broadcastLeftBatches" should "return one batch per probe batch with the same rows as broadcastLeft" in {
    val probes = Seq(
      batch(Seq((Some(1), Some(100)), (Some(3), Some(30)))),
      batch(Seq((None, Some(50)), (Some(2), Some(200)))),
      batch(Seq.empty),
    )
    val (_, batches) =
      WideJoin.broadcastLeftBatches(probes, Seq(build), leftFields, rightFields, 0, 0)
    batches.length shouldBe probes.length
    batches.map(_.length) shouldBe Vector(3, 2, 0)
    batches.flatMap(rowsOf).sorted shouldBe Seq(
      (Some(1), Some(100), Some(10)),
      (Some(1), Some(100), Some(11)),
      (Some(3), Some(30), None),
      (None, Some(50), None),
      (Some(2), Some(200), Some(20)),
    ).sorted
    val (_, single) = WideJoin.broadcastLeft(probes, Seq(build), leftFields, rightFields, 0, 0)
    batches.flatMap(rowsOf).sorted shouldBe rowsOf(single).sorted
  }

  "broadcastLeftBatches" should "return one empty batch for no probe batches" in {
    val (_, noProbes) =
      WideJoin.broadcastLeftBatches(Seq.empty, Seq(build), leftFields, rightFields, 0, 0)
    noProbes.map(_.length) shouldBe Vector(0)
  }
