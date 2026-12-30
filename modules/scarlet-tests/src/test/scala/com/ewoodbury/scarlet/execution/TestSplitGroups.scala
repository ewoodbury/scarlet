package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Partition, SortKey, WideInput}
import com.ewoodbury.scarlet.execution.Executor.{Piece, Step}
import com.ewoodbury.scarlet.execution.WideColumnExchange.ColumnSlice

/** A few groups are not split when a sort by every key follows. The rows stay the same. */
class TestSplitGroups extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val fields = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("f", ColumnKind.Float64),
    ColumnField("n", ColumnKind.Int64),
  )

  /** Whether `pieces` after groups by the first `keys` columns split them. */
  private def splits(keys: Int, pieces: Piece*): Boolean =
    val made = new AtomicInteger(0)
    val slice = ColumnSlice(fields, ColumnSlices.empty(fields))
    val groups = new SplitGroups(
      slice,
      keys,
      1,
      () => {
        val _ = made.incrementAndGet()
        Vector(Partition(Seq(slice)))
      },
    )
    SplitGroups.forPieces(groups, pieces.toVector).iterator.size shouldBe 1
    made.get() == 1

  "groups that a sort by every key follows" should "not be split" in {
    splits(1, Piece.Sort(Vector(SortKey(0, descending = false)))) shouldBe false
    splits(
      1,
      Piece.Top(Vector(SortKey(2, descending = true), SortKey(0, descending = true)), 1),
    ) shouldBe
      false
    val swapped = Piece.Narrow(Vector(Step.Project(Vector((2, "n"), (0, "x")))))
    splits(1, swapped, Piece.Sort(Vector(SortKey(1, descending = false)))) shouldBe false
  }

  "groups that may tie, or that no sort follows" should "be split" in {
    splits(1) shouldBe true
    splits(1, Piece.Limit(1, 0)) shouldBe true
    splits(1, Piece.Sort(Vector(SortKey(2, descending = false)))) shouldBe true
    splits(2, Piece.Sort(Vector(SortKey(0, descending = false)))) shouldBe true
    // Two floats that a sort holds equal can be two groups.
    val both = Vector(SortKey(0, descending = false), SortKey(1, descending = false))
    splits(2, Piece.Sort(both)) shouldBe true
    val swapped = Piece.Narrow(Vector(Step.Project(Vector((2, "n"), (0, "x")))))
    splits(1, swapped, Piece.Sort(Vector(SortKey(0, descending = false)))) shouldBe true
  }

  private def tableOf(rows: Int): Dataset[Row] =
    val columns = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("s", ColumnKind.Utf8),
      ColumnField("v", ColumnKind.Int64),
    )
    val cells = Vector(
      Vector.tabulate(rows)(at => if at % 11 == 0 then Cell.Null else Cell.Int32(at % 13 - 4)),
      Vector.tabulate(rows)(at => if at % 7 == 0 then Cell.Null else Cell.Utf8(s"s${at % 5}")),
      Vector.tabulate(rows)(at => Cell.Int64(at * 31L % 1000L)),
    )
    DatasetPlans.ofColumns(columns.zip(cells).map(WideInput.ofCells(_, _)), 3)

  "grouped rows" should "equal DuckDB's in every order" in {
    Vector(0, 1, 40, 1025, 8193).foreach { rows =>
      val input = Map("t" -> tableOf(rows))
      Vector(
        "select k, count(*) as c from t group by k order by k nulls last",
        "select count(v) as c, k as x from t group by k order by x desc nulls last limit 4",
        "select k, s, sum(v) as c from t group by k, s order by s nulls last, k nulls last",
        "select k, s, sum(v) as c from t group by k, s order by k desc nulls last, s desc nulls last",
        "select k, sum(v) as c from t group by k having sum(v) > 9 order by k nulls last",
        "select k, count(*) as c from t group by k order by c, k nulls last",
        "select s, max(v) as c from t where k > 0 group by s order by s nulls last",
      ).foreach { sql =>
        withClue(s"$rows rows, $sql: ")(duckPaths(sql, input)._1.sizeIs <= 100 shouldBe true)
      }
    }
  }
