package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.WideBatch
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check

/**
 * 686: `slicesOf` keeps a mixed slice/row partition in encounter order instead of dropping the
 * rows, and a columnar write with duplicate or renamed fields projects column-to-column instead of
 * repacking rows.
 */
class TestWideColumnExchange_686
    extends AnyFlatSpec
    with Matchers
    with WideStageSupport
    with BeforeAndAfterEach
    with ConfLifecycleNoClear:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  "slicesOf on a mixed slice/row partition" should "keep both, in encounter order" in {
    val fields = Vector(ColumnField("k", ColumnKind.Int32), ColumnField("q", ColumnKind.Int32))
    val columns =
      WideColumns(
        Vector(
          WideInput.nullableInts("k", Array(1, 0), Array(true, false)),
          WideInput.ints("q", Array(10, 20)),
        ),
      )
    val encoded = WideBatch.encode(columns)
    val slice = WideColumnExchange.ColumnSlice(fields, encoded)
    val row1 = Row(fields, Vector(Cell.Int32(2), Cell.Int32(30)))
    val row2 = Row(fields, Vector(Cell.Null, Cell.Int32(40)))
    val got = WideColumnExchange.slicesOf(Partition(Seq(row1, slice, row2)))
    got.size shouldBe 3
    Check.ref(got.lift(1).map(_.batch).orNull, encoded) shouldBe true
    val decoded = got.flatMap(s => WideBatch.decode(s.batch, s.fields))
    decoded.map(_.cells) shouldBe Vector(
      Vector(Cell.Int32(2), Cell.Int32(30)),
      Vector(Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Null, Cell.Int32(20)),
      Vector(Cell.Null, Cell.Int32(40)),
    )
  }

  "slicesOf on an empty partition" should "emit one empty-fields slice" in {
    val got = WideColumnExchange.slicesOf(Partition(Vector.empty[Row]))
    got.size shouldBe 1
    got.headOption.map(_.fields) shouldBe Some(Vector.empty[ColumnField])
    got.headOption.map(_.batch.length) shouldBe Some(0)
  }

  "a write with duplicate planned names" should "project column-to-column" in {
    val part = Partition(
      WideColumns(
        Vector(
          WideInput.nullableInts("k", Array(1, 0), Array(true, false)),
          WideInput.ints("q", Array(10, 20)),
        ),
      ),
    )
    val planned = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("k", ColumnKind.Int32),
    )
    val id = JobScope.using(486L) {
      WideColumnExchange.write(ScarletRuntime.get.shuffle, Seq(part), Vector(0), planned, 1)
    }
    val slices =
      ScarletRuntime.get.shuffle.readValues[WideColumnExchange.ColumnSlice](id, PartitionId(0))
    slices.isEmpty shouldBe false
    slices.foreach { slice =>
      slice.fields shouldBe planned
      val rows = WideColumnExchange.decodeNumbered(slice.batch, planned).toVector
      // The null-key row is dropped by partitioning, as before; the surviving row keeps
      // the planned duplicate names and both values.
      rows.map(_._2.cells) shouldBe Vector(Vector(Cell.Int32(1), Cell.Int32(10)))
    }
    ScarletRuntime.get.shuffle.releaseJob(486L)
    storedCount shouldBe 0
  }
