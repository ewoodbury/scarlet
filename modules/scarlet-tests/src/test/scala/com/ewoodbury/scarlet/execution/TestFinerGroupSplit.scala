package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Measure, Partition}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * A group of many rows is split into more parts than there are partitions. Every group must still
 * come out once, in the partition that its key hashes to.
 */
final class TestFinerGroupSplit extends AnyFlatSpec with Matchers:

  private val width = 4

  private def query = QueryContext.of(
    EngineConfig(defaultPartitions = width, threadPoolSize = width),
    ScarletRuntime.get,
    QueryOptions.default,
  )

  private val fields = Vector(
    ColumnField("a", ColumnKind.Int64),
    ColumnField("b", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int64),
  )

  private type Key = (Option[Long], Option[Int])

  /** Nearly every row is a group of its own, and some keys are null or negative. */
  private def rows(count: Int): Vector[(Key, Long)] =
    val random = new scala.util.Random(29)
    Vector.fill(count) {
      val a = if random.nextInt(50) == 0 then None else Some(random.nextLong(400000L) - 200000L)
      val b = if random.nextInt(50) == 0 then None else Some(random.nextInt(3) - 1)
      ((a, b), random.nextLong(1000L))
    }

  private def batches(rows: Vector[(Key, Long)]): Vector[ColumnBatch] =
    rows
      .grouped(4096)
      .map { run =>
        val cells = run.map { case ((a, b), v) =>
          val first = a.fold(Cell.Null: Cell)(Cell.Int64(_))
          val second = b.fold(Cell.Null: Cell)(Cell.Int32(_))
          Row(fields, Vector(first, second, Cell.Int64(v)))
        }
        WideBatch.encode(WidePack.toColumns(cells, fields))
      }
      .toVector

  /** The groups of each partition as text. */
  private def grouped(input: Vector[(Key, Long)], keys: Vector[Int]): Vector[Vector[String]] =
    val parts = Seq(Partition(batches(input).map(WideColumnExchange.ColumnSlice(fields, _))))
    ColumnGroup
      .list(parts, keys, Vector(Measure.Sum(2)), query)
      .map(
        _.data.toVector
          .flatMap(slice => WideBatch.decode(slice.batch, slice.fields).map(_.cells.mkString("|"))),
      )
      .toVector

  private def text(cell: Option[Cell]): String = s"${cell.getOrElse(Cell.Null)}"

  /** The number of rows, which every group carries first, and the sum for each key. */
  private def tallied[K](input: Vector[(Key, Long)])(keyOf: Key => K): Vector[(K, (Long, Long))] =
    input
      .groupMapReduce(row => keyOf(row._1))(row => (1L, row._2))((x, y) =>
        (x._1 + y._1, x._2 + y._2),
      )
      .toVector

  /** Shows a few groups when they differ, because there are very many. */
  private def same[A](got: Vector[A], expected: Vector[A]) =
    got.diff(expected).take(5) shouldBe Vector.empty[A]
    expected.diff(got).take(5) shouldBe Vector.empty[A]

  "A group of many rows" should "give every group once, in the partition of its key" in {
    val input = rows(300000)
    val before = ColumnGroup.finerRunsForTest
    val parts = grouped(input, Vector(0))
    ColumnGroup.finerRunsForTest should be > before
    val expected = tallied(input)(_._1).map { case (key, (count, sum)) =>
      val home = key.fold(0)(at => Math.floorMod(java.lang.Long.hashCode(at), width))
      (home, s"${text(key.map(Cell.Int64(_)))}|${Cell.Int64(count)}|${Cell.Int64(sum)}")
    }
    parts.size shouldBe width
    same(parts.zipWithIndex.flatMap((part, at) => part.map((at, _))), expected)
  }

  it should "give every group of two keys once" in {
    val input = rows(300000)
    val before = ColumnGroup.finerRunsForTest
    val parts = grouped(input, Vector(1, 0))
    ColumnGroup.finerRunsForTest should be > before
    val expected = tallied(input)(identity).map { case ((a, b), (count, sum)) =>
      s"${text(b.map(Cell.Int32(_)))}|${text(a.map(Cell.Int64(_)))}|${Cell.Int64(count)}|${Cell.Int64(sum)}"
    }
    parts.size shouldBe width
    same(parts.flatten, expected)
  }

  it should "not split finer when the rows are few" in {
    val before = ColumnGroup.finerRunsForTest
    val _ = grouped(rows(60000), Vector(0))
    ColumnGroup.finerRunsForTest shouldBe before
  }
