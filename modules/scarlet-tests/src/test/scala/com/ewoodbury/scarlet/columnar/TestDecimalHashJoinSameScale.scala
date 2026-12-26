package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

class TestDecimalHashJoinSameScale extends AnyFlatSpec with Matchers:

  private def side(
      precision: Int,
      scale: Int,
      keys: Seq[Option[Long]],
      values: Seq[Option[Long]],
  ): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Decimal(precision, scale), LogicalType.Int64),
      Vector(
        DecimalColumn.of(
          precision,
          scale,
          keys.map(_.getOrElse(0L)).toArray,
          Validity.packed(keys.map(_.isDefined).toArray),
          keys.size,
        ),
        Int64Column.of(
          values.map(_.getOrElse(0L)).toArray,
          Validity.packed(values.map(_.isDefined).toArray),
          values.size,
        ),
      ),
      keys.size,
    )

  private def join(build: ColumnBatch, probe: ColumnBatch): ColumnBatch =
    DecimalHashJoin.inner(
      HashJoin.JoinSide(build, key = 0, value = 1),
      HashJoin.JoinSide(probe, key = 0, value = 1),
    )

  private def rows(batch: ColumnBatch): Seq[(Long, Option[Long], Option[Long])] =
    val keys = ColumnHash.int64At(batch, 0)
    val buildValues = ColumnHash.int64At(batch, 1)
    val probeValues = ColumnHash.int64At(batch, 2)
    (0 until batch.length).map { row =>
      (
        keys.values(row),
        if (buildValues.isValid(row)) Some(buildValues.values(row)) else None,
        if (probeValues.isValid(row)) Some(probeValues.values(row)) else None,
      )
    }

  "same-scale decimal join" should "match raw unscaled equality, newest build row first" in {
    val build = side(9, 2, Seq(Some(150L), Some(15L), Some(150L), Some(-25L)), Seq(Some(10L), Some(11L), Some(12L), Some(13L)))
    val probe = side(9, 2, Seq(Some(150L), Some(25L), Some(15L), Some(-25L)), Seq(Some(100L), Some(101L), Some(102L), Some(103L)))
    rows(join(build, probe)) shouldBe Seq(
      (150L, Some(12L), Some(100L)),
      (150L, Some(10L), Some(100L)),
      (15L, Some(11L), Some(102L)),
      (-25L, Some(13L), Some(103L)),
    )
  }

  it should "not match distinct raw values at the same scale" in {
    val build = side(9, 2, Seq(Some(150L)), Seq(Some(10L)))
    val probe = side(9, 2, Seq(Some(15L), Some(151L)), Seq(Some(100L), Some(101L)))
    join(build, probe).length shouldBe 0
  }

  "different-scale decimal join" should "match through trailing zeros" in {
    // Build scale 2: 1.50 (150), 1.5 as 15 at scale 1 probe, 2.00 (200) vs probe 2 at scale 0.
    val build = side(9, 2, Seq(Some(150L), Some(200L), Some(25L)), Seq(Some(10L), Some(11L), Some(12L)))
    val probe = side(9, 1, Seq(Some(15L), Some(20L), Some(3L)), Seq(Some(100L), Some(101L), Some(102L)))
    rows(join(build, probe)) shouldBe Seq(
      (150L, Some(10L), Some(100L)),
      (200L, Some(11L), Some(101L)),
    )
  }

  it should "match a finer probe scale against a coarser build scale" in {
    val build = side(9, 0, Seq(Some(2L), Some(3L)), Seq(Some(10L), Some(11L)))
    val probe = side(9, 2, Seq(Some(200L), Some(250L), Some(300L)), Seq(Some(100L), Some(101L), Some(102L)))
    rows(join(build, probe)) shouldBe Seq(
      (2L, Some(10L), Some(100L)),
      (3L, Some(11L), Some(102L)),
    )
  }

  it should "match zero across scales and never match null keys" in {
    val build = side(9, 2, Seq(Some(0L), None, Some(100L)), Seq(Some(10L), Some(11L), Some(12L)))
    val probe = side(9, 0, Seq(Some(0L), None, Some(1L)), Seq(Some(100L), Some(101L), Some(102L)))
    rows(join(build, probe)) shouldBe Seq(
      (0L, Some(10L), Some(100L)),
      (100L, Some(12L), Some(102L)),
    )
  }

  it should "return an empty batch for an empty build or probe" in {
    val empty = side(9, 2, Seq.empty, Seq.empty)
    val build = side(9, 2, Seq(Some(150L)), Seq(Some(10L)))
    val probe = side(9, 2, Seq(Some(150L)), Seq(Some(100L)))
    join(empty, probe).length shouldBe 0
    join(build, empty).length shouldBe 0
  }

  it should "preserve output validity of null build and probe values" in {
    val build = side(9, 2, Seq(Some(150L)), Seq(None))
    val probe = side(9, 2, Seq(Some(150L)), Seq(None))
    rows(join(build, probe)) shouldBe Seq((150L, Option.empty[Long], Option.empty[Long]))
  }

  "buildOnce" should "probe many batches at mixed scales" in {
    val table = DecimalHashJoin.buildOnce(
      DecimalColumn.of(9, 2, Array(150L, 200L), Validity.allValid(2), 2),
      Int64Column.of(Array(10L, 11L), Validity.allValid(2), 2),
    )
    rows(table.write(
      DecimalColumn.of(9, 2, Array(150L), Validity.allValid(1), 1),
      Int64Column.of(Array(100L), Validity.allValid(1), 1),
    )) shouldBe Seq((150L, Some(10L), Some(100L)))
    rows(table.write(
      DecimalColumn.of(9, 0, Array(2L), Validity.allValid(1), 1),
      Int64Column.of(Array(101L), Validity.allValid(1), 1),
    )) shouldBe Seq((200L, Some(11L), Some(101L)))
  }
