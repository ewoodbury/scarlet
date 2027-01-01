package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1053: window frames and `PARTITION BY` over NULL keys. `ROW_NUMBER`, `RANK`,
 * `DENSE_RANK`, `LAG`/`LEAD` and windowed `SUM`/`AVG` with `ROWS BETWEEN` frames over NULL
 * partition and order keys, ties broken explicitly, after joins and filters, against the DuckDB
 * oracle through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB
 * oracle). NULL partition keys group together; `LAG`/`LEAD` over a NULL value return NULL, and the
 * default fills only the first/last rows of a partition.
 */
final class TestWindowFramesNulls1053 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
        WideInput.nullableInts(
          "g",
          Array(1, 1, 0, 2, 2, 1, 0, 3),
          Array(true, true, false, true, true, true, false, true),
        ),
        WideInput.nullableInts(
          "v",
          Array(10, 20, 20, 30, 0, 15, 25, 35),
          Array(true, true, true, true, false, true, true, true),
        ),
        WideInput.nullableInts(
          "w",
          Array(5, 5, 0, 10, 10, 5, 5, 10),
          Array.fill(8)(true),
        ),
      ),
      2,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("g", Array(1, 2, 3), Array.fill(3)(true)),
        WideInput.ints("n", Array(100, 200, 300)),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.emptyIntArray),
        WideInput.nullableInts("g", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("v", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  "row_number by partition" should "number the NULL partition separately" in {
    val _ = agreePaths(
      "select id, row_number() over (partition by g order by id) as rn from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Int32(5), Cell.Int64(2)),
        Vector(Cell.Int32(6), Cell.Int64(3)),
        Vector(Cell.Int32(7), Cell.Int64(2)),
        Vector(Cell.Int32(8), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "rank by value" should "skip ranks after ties and treat NULLs as smallest" in {
    val _ = agreePaths(
      "select id, rank() over (partition by g order by v) as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(3)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Int32(5), Cell.Int64(2)),
        Vector(Cell.Int32(6), Cell.Int64(2)),
        Vector(Cell.Int32(7), Cell.Int64(2)),
        Vector(Cell.Int32(8), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "dense_rank by value" should "not skip ranks after ties" in {
    val _ = agreePaths(
      "select id, dense_rank() over (partition by g order by v) as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(3)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Int32(5), Cell.Int64(2)),
        Vector(Cell.Int32(6), Cell.Int64(2)),
        Vector(Cell.Int32(7), Cell.Int64(2)),
        Vector(Cell.Int32(8), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "rank" should "skip after a tie, dense_rank should not" in {
    // A tie followed by a larger value separates the two: rank goes 1, 2, 2, 4
    // while dense_rank goes 1, 2, 2, 3. The fixture above has no ties at all.
    val ties: Map[String, Dataset[Row]] = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3, 4)),
          WideInput.ints("v", Array(10, 20, 20, 30)),
        ),
        1,
      ),
    )
    val _ = agreePaths(
      "select id, rank() over (order by v) as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Int64(2)),
        Vector(Cell.Int32(4), Cell.Int64(4)),
      ),
      ties,
    )
    val _ = agreePaths(
      "select id, dense_rank() over (order by v) as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Int64(2)),
        Vector(Cell.Int32(4), Cell.Int64(3)),
      ),
      ties,
    )
  }

  "rank with a tiebreak" should "be unique within a partition" in {
    val _ = agreePaths(
      "select id, rank() over (partition by g order by v, id) as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(3)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Int32(5), Cell.Int64(2)),
        Vector(Cell.Int32(6), Cell.Int64(2)),
        Vector(Cell.Int32(7), Cell.Int64(2)),
        Vector(Cell.Int32(8), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "lag" should "carry the previous value, NULL first in a partition" in {
    val _ = agreePaths(
      "select id, lag(v) over (partition by g order by id) as p from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int32(10)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Int32(30)),
        Vector(Cell.Int32(6), Cell.Int32(20)),
        Vector(Cell.Int32(7), Cell.Int32(20)),
        Vector(Cell.Int32(8), Cell.Null),
      ),
      tables,
    )
  }

  "lead" should "carry the next value, NULL last in a partition" in {
    val _ = agreePaths(
      "select id, lead(v) over (partition by g order by id) as p from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(2), Cell.Int32(15)),
        Vector(Cell.Int32(3), Cell.Int32(25)),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), Cell.Null),
        Vector(Cell.Int32(8), Cell.Null),
      ),
      tables,
    )
  }

  "lag with a default" should "fill only the first row of a partition" in {
    val _ = agreePaths(
      "select id, lag(v, 1, -1) over (partition by g order by id) as p from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(-1)),
        Vector(Cell.Int32(2), Cell.Int32(10)),
        Vector(Cell.Int32(3), Cell.Int32(-1)),
        Vector(Cell.Int32(4), Cell.Int32(-1)),
        Vector(Cell.Int32(5), Cell.Int32(30)),
        Vector(Cell.Int32(6), Cell.Int32(20)),
        Vector(Cell.Int32(7), Cell.Int32(20)),
        Vector(Cell.Int32(8), Cell.Int32(-1)),
      ),
      tables,
    )
  }

  "lag over a value key" should "sort by value then id" in {
    val _ = agreePaths(
      "select id, lag(v) over (order by v, id) as p from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int32(15)),
        Vector(Cell.Int32(3), Cell.Int32(20)),
        Vector(Cell.Int32(4), Cell.Int32(25)),
        Vector(Cell.Int32(5), Cell.Int32(35)),
        Vector(Cell.Int32(6), Cell.Int32(10)),
        Vector(Cell.Int32(7), Cell.Int32(20)),
        Vector(Cell.Int32(8), Cell.Int32(30)),
      ),
      tables,
    )
  }

  "sum with a one-preceding frame" should "add the previous row in the partition" in {
    val _ = agreePaths(
      "select id, sum(v) over (partition by g order by id rows between 1 preceding and current row) as s from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(10)),
        Vector(Cell.Int32(2), Cell.Int64(30)),
        Vector(Cell.Int32(3), Cell.Int64(20)),
        Vector(Cell.Int32(4), Cell.Int64(30)),
        Vector(Cell.Int32(5), Cell.Int64(30)),
        Vector(Cell.Int32(6), Cell.Int64(35)),
        Vector(Cell.Int32(7), Cell.Int64(45)),
        Vector(Cell.Int32(8), Cell.Int64(35)),
      ),
      tables,
    )
  }

  "sum with an unbounded frame" should "total the partition" in {
    val _ = agreePaths(
      "select id, sum(v) over (partition by g order by id rows between unbounded preceding and unbounded following) as s from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(45)),
        Vector(Cell.Int32(2), Cell.Int64(45)),
        Vector(Cell.Int32(3), Cell.Int64(45)),
        Vector(Cell.Int32(4), Cell.Int64(30)),
        Vector(Cell.Int32(5), Cell.Int64(30)),
        Vector(Cell.Int32(6), Cell.Int64(45)),
        Vector(Cell.Int32(7), Cell.Int64(45)),
        Vector(Cell.Int32(8), Cell.Int64(35)),
      ),
      tables,
    )
  }

  "avg with a one-either-side frame" should "average the current and neighbouring rows" in {
    val _ = agreePaths(
      "select id, avg(v) over (partition by g order by v rows between 1 preceding and 1 following) as a from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Float64(12.5)),
        Vector(Cell.Int32(2), Cell.Float64(17.5)),
        Vector(Cell.Int32(3), Cell.Float64(22.5)),
        Vector(Cell.Int32(4), Cell.Float64(30.0)),
        Vector(Cell.Int32(5), Cell.Float64(30.0)),
        Vector(Cell.Int32(6), Cell.Float64(15.0)),
        Vector(Cell.Int32(7), Cell.Float64(22.5)),
        Vector(Cell.Int32(8), Cell.Float64(35.0)),
      ),
      tables,
    )
  }

  "count with a forward frame" should "count the current and following rows" in {
    val _ = agreePaths(
      "select id, count(*) over (partition by g order by id rows between current row and unbounded following) as c from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(3)),
        Vector(Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Int64(2)),
        Vector(Cell.Int32(4), Cell.Int64(2)),
        Vector(Cell.Int32(5), Cell.Int64(1)),
        Vector(Cell.Int32(6), Cell.Int64(1)),
        Vector(Cell.Int32(7), Cell.Int64(1)),
        Vector(Cell.Int32(8), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "sum without a partition" should "run a middle frame over the whole input" in {
    val _ = agreePaths(
      "select id, sum(v) over (order by id rows between 2 preceding and 1 preceding) as s from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int64(10)),
        Vector(Cell.Int32(3), Cell.Int64(30)),
        Vector(Cell.Int32(4), Cell.Int64(40)),
        Vector(Cell.Int32(5), Cell.Int64(50)),
        Vector(Cell.Int32(6), Cell.Int64(30)),
        Vector(Cell.Int32(7), Cell.Int64(15)),
        Vector(Cell.Int32(8), Cell.Int64(40)),
      ),
      tables,
    )
  }

  "sum with an unbounded preceding frame" should "accumulate from the partition start" in {
    val _ = agreePaths(
      "select id, sum(v) over (partition by g order by id rows between unbounded preceding and current row) as s from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(10)),
        Vector(Cell.Int32(2), Cell.Int64(30)),
        Vector(Cell.Int32(3), Cell.Int64(20)),
        Vector(Cell.Int32(4), Cell.Int64(30)),
        Vector(Cell.Int32(5), Cell.Int64(30)),
        Vector(Cell.Int32(6), Cell.Int64(45)),
        Vector(Cell.Int32(7), Cell.Int64(45)),
        Vector(Cell.Int32(8), Cell.Int64(35)),
      ),
      tables,
    )
  }

  "window over a filtered input" should "number only the kept rows" in {
    val _ = agreePaths(
      "select id, row_number() over (partition by g order by id) as rn from t where v is not null order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Int32(6), Cell.Int64(3)),
        Vector(Cell.Int32(7), Cell.Int64(2)),
        Vector(Cell.Int32(8), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "window over a join" should "partition the joined rows" in {
    val _ = agreePaths(
      "select t.id, row_number() over (partition by t.g order by t.id) as rn from t join b on t.g = b.g order by t.id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Int32(5), Cell.Int64(2)),
        Vector(Cell.Int32(6), Cell.Int64(3)),
        Vector(Cell.Int32(8), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "window in a derived table" should "number the inner rows" in {
    val _ = agreePaths(
      "select q.id, q.rn from (select id, row_number() over (partition by g order by id) as rn from t) q order by q.id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Int32(5), Cell.Int64(2)),
        Vector(Cell.Int32(6), Cell.Int64(3)),
        Vector(Cell.Int32(7), Cell.Int64(2)),
        Vector(Cell.Int32(8), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "window on an empty input" should "publish nothing" in {
    val _ = agreePaths(
      "select id, row_number() over (partition by g order by id) as rn from empty order by id",
      List.empty,
      tables,
    )
  }
