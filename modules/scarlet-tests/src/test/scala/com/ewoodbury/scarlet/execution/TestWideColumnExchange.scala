package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.{ColumnBatch, LogicalType}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check

/**
 * [[WideColumnExchange]] writes column batches, not `(key, (index, row))` tuples, through the
 * job-scoped [[com.ewoodbury.scarlet.runtime.api.ShuffleService]]. Miss-path group and join still
 * match the oracles when columnar execution is off.
 */
class TestWideColumnExchange
    extends AnyFlatSpec
    with Matchers
    with WideStageSupport
    with BeforeAndAfterEach:

  private val originalConf = ScarletConf.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(
      originalConf.copy(
        columnarExecution = false,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultShufflePartitions = 4,
        spillEnabled = false,
      ),
    )

  override def afterEach(): Unit =
    ScarletConf.set(originalConf)
    ()

  "a column exchange write" should "store column batches and release them with the job" in {
    val before = storedCount
    val id = JobScope.using(42L) {
      WideColumnExchange.write(
        ScarletRuntime.get.shuffle,
        ExecutionService.get.executePartitions(source.plan),
        Vector(0),
        Vector(ColumnField("k", ColumnKind.Int32), ColumnField("q", ColumnKind.Int32)),
        4,
      )
    }
    val shuffle = ScarletRuntime.get.shuffle
    val batches = (0 until 4).flatMap { index =>
      shuffle.readValues[WideColumnExchange.ColumnSlice](id, PartitionId(index))
    }
    batches.isEmpty shouldBe false
    batches.foreach { slice =>
      slice.batch shouldBe a[ColumnBatch]
      slice.fields.isEmpty shouldBe false
    }
    storedCount should be > before
    shuffle.releaseJob(42L)
    storedCount shouldBe before
  }

  "a gathered write" should "store input column batches as-is and release them with the job" in {
    val before = storedCount
    val part =
      ExecutionService.get.executePartitions(source.plan).lift(0).getOrElse(fail("no part"))
    val columns = part.data match
      case c: WideColumns => c
      case other => fail(s"expected WideColumns, found $other")
    val encoded = com.ewoodbury.scarlet.columnar.WideBatch.encode(columns)
    val slice = WideColumnExchange.ColumnSlice(columns.fields, encoded)
    val id = JobScope.using(44L) {
      ScarletRuntime.get.shuffle.writePartitioned(Map(PartitionId(0) -> Vector(slice)))
    }
    val slices =
      ScarletRuntime.get.shuffle.readValues[WideColumnExchange.ColumnSlice](id, PartitionId(0))
    slices.size shouldBe 1
    slices.lift(0).map(_.fields) shouldBe Some(columns.fields)
    Check.ref(slices.lift(0).map(_.batch).orNull, encoded) shouldBe true
    storedCount should be > before
    ScarletRuntime.get.shuffle.releaseJob(44L)
    storedCount shouldBe before
  }

  "a group miss after a column exchange" should "match the oracle checksum" in {
    val planned = source.groupColumns(0, 1)
    checksum(planned, WideGroupRows.partitions(planned.plan))
    storedCount shouldBe 0
  }

  "a join miss after a column exchange" should "match the oracle checksum" in {
    val planned = source.hashJoinColumns(right, 0, 0)
    checksum(planned, WideJoinRows.partitions(planned.plan))
    storedCount shouldBe 0
  }

  "a group of a plain-row source with no planning-time schema" should
    "match the oracle checksum when columnar is off" in {
      val planned = plain(sourceRows).groupColumns(0, 1)
      WideFields.known(plain(sourceRows).plan).isDefined shouldBe false
      checksum(planned, WideGroupRows.partitions(planned.plan))
      storedCount shouldBe 0
    }

  "a join of plain-row sources with no planning-time schema" should
    "match the oracle checksum when columnar is off" in {
      val planned = plain(sourceRows).hashJoinColumns(plain(rightRows), 0, 0)
      WideFields.known(plain(sourceRows).plan).isDefined shouldBe false
      checksum(planned, WideJoinRows.partitions(planned.plan))
      storedCount shouldBe 0
    }

  "an empty plain-row group with no planning-time schema" should "return an empty result" in {
    val planned = plain(Vector.empty, parts = 4).groupColumns(0, 1)
    val staged = ExecutionService.get.executePartitions(planned.plan)
    cellsInOrder(staged).isEmpty shouldBe true
    storedCount shouldBe 0
  }

  "an empty plain-row global group with no planning-time schema" should
    "not throw and should release shuffle data" in {
      val planned =
        plain(Vector.empty, parts = 4).groupColumns(Vector.empty, Vector(Measure.Sum(1)))
      val staged = ExecutionService.get.executePartitions(planned.plan)
      // No planning-time fields means no typed measure column; the result is still produced and
      // the shuffle is released. A known-schema empty global group emits one row.
      storedCount shouldBe 0
      val _ = staged
    }

  "an empty plain-row join with no planning-time schema" should "return an empty result" in {
    val planned =
      plain(Vector.empty, parts = 4).hashJoinColumns(plain(Vector.empty, parts = 4), 0, 0)
    val staged = ExecutionService.get.executePartitions(planned.plan)
    cellsInOrder(staged).isEmpty shouldBe true
    storedCount shouldBe 0
  }

  "a join whose right side has a decimal payload" should
    "match the oracle across four partitions with negative and repeated keys" in {
      val planned = decimalLeft.hashJoinColumns(decimalRight, 0, 0)
      checksum(planned, WideJoinRows.partitions(planned.plan))
      storedCount shouldBe 0
    }

  "a column exchange write" should
    "re-encode a decimal column whose precision or scale does not match the planned schema" in {
      val part = Partition(
        WideColumns(
          Vector(
            WideInput.ints("k", Array(1)),
            WideInput.decimals("v", 4, 2, Array(100L)),
          ),
        ),
      )
      val planned = Vector(
        ColumnField("k", ColumnKind.Int32),
        ColumnField("v", ColumnKind.Decimal(18, 4)),
      )
      val id = JobScope.using(43L) {
        WideColumnExchange.write(ScarletRuntime.get.shuffle, Seq(part), Vector(0), planned, 1)
      }
      val slices =
        ScarletRuntime.get.shuffle.readValues[WideColumnExchange.ColumnSlice](id, PartitionId(0))
      slices.isEmpty shouldBe false
      slices.foreach { slice =>
        slice.fields shouldBe planned
        slice.batch.schema should contain(LogicalType.Decimal(18, 4))
        slice.batch.schema should not contain LogicalType.Decimal(4, 2)
      }
      val rows = slices.flatMap(slice => WideColumnExchange.decodeNumbered(slice.batch, planned))
      rows.map(_._2.cells) shouldBe Vector(Vector(Cell.Int32(1), Cell.Decimal(18, 4, 100L)))
      ScarletRuntime.get.shuffle.releaseJob(43L)
      storedCount shouldBe 0
    }

  private def plain(rows: Vector[WideRow], parts: Int = 4): DistCollection[WideRow] =
    val n = math.max(parts, 1)
    val slices = Vector.tabulate(n) { index =>
      val data = rows.zipWithIndex.collect { case (row, at) if at % n == index => row }
      Partition(data)
    }
    DistCollection(Plan.Source(slices, Plan.SourceDescriptor.Unknown))

  private def sourceRows: Vector[WideRow] =
    val fields = Vector(ColumnField("k", ColumnKind.Int32), ColumnField("q", ColumnKind.Int32))
    Vector(
      WideRow(fields, Vector(Cell.Int32(1), Cell.Int32(10))),
      WideRow(fields, Vector(Cell.Int32(1), Cell.Int32(0))),
      WideRow(fields, Vector(Cell.Null, Cell.Int32(7))),
      WideRow(fields, Vector(Cell.Int32(2), Cell.Int32(4))),
      WideRow(fields, Vector(Cell.Int32(2), Cell.Int32(8))),
    )

  private def rightRows: Vector[WideRow] =
    val fields = Vector(ColumnField("k", ColumnKind.Int32), ColumnField("p", ColumnKind.Int64))
    Vector(
      WideRow(fields, Vector(Cell.Int32(2), Cell.Int64(5L))),
      WideRow(fields, Vector(Cell.Int32(2), Cell.Null)),
      WideRow(fields, Vector(Cell.Int32(1), Cell.Int64(100L))),
      WideRow(fields, Vector(Cell.Int32(1), Cell.Int64(7L))),
    )

  private def decimalLeft: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array(-1, -1, 0, 2, 2, 3)),
        WideInput.ints("q", Array(10, 11, 7, 4, 8, 9)),
      ),
      4,
    )

  private def decimalRight: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array(-1, 2, 2, 3, 3)),
        WideInput.decimals("v", 4, 2, Array(100L, 50L, 25L, 75L, 10L)),
      ),
      4,
    )

  private def source: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 1, 0, 2, 2), Array(true, true, false, true, true)),
        WideInput.ints("q", Array(10, 0, 7, 4, 8)),
      ),
      2,
    )

  private def right: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array(2, 2, 1, 1)),
        WideInput.nullableLongs("p", Array(5L, 0L, 100L, 7L), Array(true, false, true, true)),
      ),
      2,
    )
