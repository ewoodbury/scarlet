package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, GroupShape, Plan, Rel, WideInput}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check

/**
 * Group by two int or long columns. A null in either key is dropped. The plan is not `GroupByKey`.
 * Both paths match a fold of the same rows.
 */
class TestTwoKeyGroup extends AnyFlatSpec with Matchers with BeforeAndAfterEach with ConfLifecycle:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 32,
        threadPoolSize = 2,
        defaultPartitions = 4,
        spillEnabled = false,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  "two int keys" should "keep a null second key and match a row fold" in {
    val count = 3000
    val left = Array.tabulate(count)(index => index % 40)
    val right = Array.tabulate(count)(index => index % 25)
    val measure = Array.tabulate(count)(index => (index % 7) - 3)
    val leftPresent = Array.fill(count)(true)
    val rightPresent = Array.tabulate(count)(index => index % 17 != 0)
    val measurePresent = Array.tabulate(count)(index => index % 13 != 0)
    val table = ints(left, leftPresent, right, rightPresent, measure, measurePresent)
    table.plan match
      case Plan.RelOp(Rel.Aggregate(_, keys, measures, None), _)
          if GroupShape.classic(keys, measures).exists { shape =>
            shape.key2.isDefined && shape.distinct.isEmpty && shape.textMin.isEmpty
          } =>
        Check.text(table.plan).contains("GroupByKey") shouldBe false
      case other =>
        fail(Check.text(other))
    val expected = foldInts(left, leftPresent, right, rightPresent, measure, measurePresent)
    both(table) shouldBe expected
  }

  it should "keep a null first key" in {
    val table = ints(
      Array(1, 1, 2),
      Array(true, false, true),
      Array(10, 10, 11),
      Array(true, true, true),
      Array(5, 8, 4),
      Array(true, true, true),
    )
    both(table) shouldBe Vector(
      Vector(
        Cell.Null,
        Cell.Int32(10),
        Cell.Int64(1),
        Cell.Int64(8),
        Cell.Int32(8),
        Cell.Int32(8),
      ),
      Vector(
        Cell.Int32(1),
        Cell.Int32(10),
        Cell.Int64(1),
        Cell.Int64(5),
        Cell.Int32(5),
        Cell.Int32(5),
      ),
      Vector(
        Cell.Int32(2),
        Cell.Int32(11),
        Cell.Int64(1),
        Cell.Int64(4),
        Cell.Int32(4),
        Cell.Int32(4),
      ),
    )
  }

  it should "keep a group whose measure is null" in {
    val table = ints(
      Array(1),
      Array(true),
      Array(2),
      Array(true),
      Array(9),
      Array(false),
    )
    both(table) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int64(1), Cell.Null, Cell.Null, Cell.Null),
    )
  }

  "an int and a long key" should "match a row fold" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("a", Array(1, 1, 1, 2)),
        WideInput
          .nullableLongs("b", Array(100L, 100L, 200L, 100L), Array(true, true, true, false)),
        WideInput.ints("m", Array(3, 4, 5, 9)),
      ),
      4,
    )
    val grouped = table.groupColumns(0, 1, 2)
    both(grouped) shouldBe Vector(
      Vector(
        Cell.Int32(1),
        Cell.Int64(100L),
        Cell.Int64(2),
        Cell.Int64(7),
        Cell.Int32(3),
        Cell.Int32(4),
      ),
      Vector(
        Cell.Int32(1),
        Cell.Int64(200L),
        Cell.Int64(1),
        Cell.Int64(5),
        Cell.Int32(5),
        Cell.Int32(5),
      ),
      Vector(
        Cell.Int32(2),
        Cell.Null,
        Cell.Int64(1),
        Cell.Int64(9),
        Cell.Int32(9),
        Cell.Int32(9),
      ),
    )
  }

  "two long keys" should "match a row fold" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.longs("a", Array(1L, 1L, -4L)),
        WideInput.longs("b", Array(8L, 9L, 8L)),
        WideInput.longs("m", Array(2L, 3L, -5L)),
      ),
      2,
    )
    both(table.groupColumns(0, 1, 2)) shouldBe Vector(
      Vector(
        Cell.Int64(-4L),
        Cell.Int64(8L),
        Cell.Int64(1),
        Cell.Int64(-5L),
        Cell.Int64(-5L),
        Cell.Int64(-5L),
      ),
      Vector(
        Cell.Int64(1L),
        Cell.Int64(8L),
        Cell.Int64(1),
        Cell.Int64(2L),
        Cell.Int64(2L),
        Cell.Int64(2L),
      ),
      Vector(
        Cell.Int64(1L),
        Cell.Int64(9L),
        Cell.Int64(1),
        Cell.Int64(3L),
        Cell.Int64(3L),
        Cell.Int64(3L),
      ),
    )
  }

  "the same column twice" should "be refused" in {
    val table = SqlTables.ints("a", Array(1, 2))
    an[IllegalArgumentException] should be thrownBy table.groupColumns(0, 0, 0)
  }

  "a Float32 key" should "group through the wide group like a row fold" in {
    val table = DatasetPlans
      .ofColumns(
        Vector(
          WideInput.ints("a", Array(1, 2)),
          WideInput.floats("b", Array(1.0f, 2.0f)),
          WideInput.ints("m", Array(3, 4)),
        ),
        1,
      )
      .groupColumns(0, 1, 2)
    PhysicalPlanner.lower(table.plan).isDefined shouldBe true
    both(table) shouldBe Vector(
      Vector(
        Cell.Int32(1),
        Cell.Float32(1.0f),
        Cell.Int64(1),
        Cell.Int64(3),
        Cell.Int32(3),
        Cell.Int32(3),
      ),
      Vector(
        Cell.Int32(2),
        Cell.Float32(2.0f),
        Cell.Int64(1),
        Cell.Int64(4),
        Cell.Int32(4),
        Cell.Int32(4),
      ),
    )
  }

  private def ints(
      left: Array[Int],
      leftPresent: Array[Boolean],
      right: Array[Int],
      rightPresent: Array[Boolean],
      measure: Array[Int],
      measurePresent: Array[Boolean],
  ): Dataset[Row] =
    DatasetPlans
      .ofColumns(
        Vector(
          WideInput.nullableInts("a", left, leftPresent),
          WideInput.nullableInts("b", right, rightPresent),
          WideInput.nullableInts("m", measure, measurePresent),
        ),
        4,
      )
      .groupColumns(0, 1, 2)

  private def both(table: Dataset[Row]): Vector[Vector[Cell]] =
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    val columnar = sorted(table.collect())
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val rows = sorted(table.collect())
    columnar shouldBe rows
    columnar

  private def sorted(rows: Iterable[Row]): Vector[Vector[Cell]] =
    rows.map(_.cells).toVector.sortWith(before)

  private def before(left: Vector[Cell], right: Vector[Cell]): Boolean =
    (left.headOption, right.headOption) match
      case (Some(Cell.Null), Some(_)) => true
      case (Some(_), Some(Cell.Null)) => false
      case (Some(Cell.Int32(l)), Some(Cell.Int32(r))) if l != r => l < r
      case (Some(Cell.Int64(l)), Some(Cell.Int64(r))) if l != r => l < r
      case _ =>
        (left.lift(1), right.lift(1)) match
          case (Some(Cell.Null), Some(_)) => true
          case (Some(_), Some(Cell.Null)) => false
          case (Some(Cell.Int32(l)), Some(Cell.Int32(r))) => l < r
          case (Some(Cell.Int64(l)), Some(Cell.Int64(r))) => l < r
          case _ => false

  private def foldInts(
      left: Array[Int],
      leftPresent: Array[Boolean],
      right: Array[Int],
      rightPresent: Array[Boolean],
      measure: Array[Int],
      measurePresent: Array[Boolean],
  ): Vector[Vector[Cell]] =
    val groups =
      left.indices.foldLeft(
        Map.empty[(Option[Int], Option[Int]), (Long, Long, Int, Int, Boolean)],
      ) { (acc, index) =>
        val key =
          (Option.when(leftPresent(index))(left(index)), Option.when(rightPresent(index))(right(index)))
        val (count, sum, min, max, seen) = acc.getOrElse(key, (0L, 0L, 0, 0, false))
        val next =
          if (!measurePresent(index)) then (count + 1L, sum, min, max, seen)
          else if (!seen) then
            (count + 1L, measure(index).toLong, measure(index), measure(index), true)
          else
            (
              count + 1L,
              sum + measure(index).toLong,
              math.min(min, measure(index)),
              math.max(max, measure(index)),
              true,
            )
        acc + (key -> next)
      }
    groups.toVector.sortBy((key, _) => key).map {
      case ((key, key2), (count, sum, min, max, seen)) =>
        val keyCells: Vector[Cell] = Vector(
          key.fold[Cell](Cell.Null)(Cell.Int32(_)),
          key2.fold[Cell](Cell.Null)(Cell.Int32(_)),
        )
        if (seen) then
          keyCells ++ Vector(Cell.Int64(count), Cell.Int64(sum), Cell.Int32(min), Cell.Int32(max))
        else keyCells ++ Vector(Cell.Int64(count), Cell.Null, Cell.Null, Cell.Null)
    }
