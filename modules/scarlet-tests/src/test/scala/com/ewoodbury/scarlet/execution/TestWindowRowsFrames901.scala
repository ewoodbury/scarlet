package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * ROWS BETWEEN frames on sum, avg, min, and max, with and without PARTITION BY, including nulls.
 * Rows match optimize off, the row path, and the DuckDB oracle.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestWindowRowsFrames901 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "sum rows between 1 preceding and current row" should "match DuckDB" in {
    val sql =
      "select id, sum(v) over (order by id rows between 1 preceding and current row) as s " +
        "from frames order by id"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Int64(10)),
        Vector(Cell.Int32(2), Cell.Int64(10)),
        Vector(Cell.Int32(3), Cell.Int64(30)),
        Vector(Cell.Int32(4), Cell.Int64(70)),
        Vector(Cell.Int32(5), Cell.Int64(90)),
        Vector(Cell.Int32(6), Cell.Int64(50)),
      ),
      tables,
    )
  }

  "sum rows between current row and 1 following" should "match DuckDB" in {
    val sql =
      "select id, sum(v) over (order by id rows between current row and 1 following) as s " +
        "from frames order by id"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Int64(10)),
        Vector(Cell.Int32(2), Cell.Int64(30)),
        Vector(Cell.Int32(3), Cell.Int64(70)),
        Vector(Cell.Int32(4), Cell.Int64(90)),
        Vector(Cell.Int32(5), Cell.Int64(50)),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      tables,
    )
  }

  "sum rows between unbounded preceding and unbounded following" should "match DuckDB" in {
    val sql =
      "select id, sum(v) over (order by id rows between unbounded preceding and unbounded following) as s " +
        "from frames order by id"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Int64(130)),
        Vector(Cell.Int32(2), Cell.Int64(130)),
        Vector(Cell.Int32(3), Cell.Int64(130)),
        Vector(Cell.Int32(4), Cell.Int64(130)),
        Vector(Cell.Int32(5), Cell.Int64(130)),
        Vector(Cell.Int32(6), Cell.Int64(130)),
      ),
      tables,
    )
  }

  "sum rows between 2 preceding and 1 following partitioned" should "match DuckDB" in {
    val sql =
      "select id, sum(v) over (partition by g order by id rows between 2 preceding and 1 following) as s " +
        "from frames order by id"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Int64(10)),
        Vector(Cell.Int32(2), Cell.Int64(40)),
        Vector(Cell.Int32(3), Cell.Int64(40)),
        Vector(Cell.Int32(4), Cell.Int64(90)),
        Vector(Cell.Int32(5), Cell.Int64(90)),
        Vector(Cell.Int32(6), Cell.Int64(90)),
      ),
      tables,
    )
  }

  "avg rows between 1 preceding and current row" should "match DuckDB" in {
    val sql =
      "select id, avg(v) over (order by id rows between 1 preceding and current row) as a " +
        "from frames order by id"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Float64(10.0)),
        Vector(Cell.Int32(2), Cell.Float64(10.0)),
        Vector(Cell.Int32(3), Cell.Float64(30.0)),
        Vector(Cell.Int32(4), Cell.Float64(35.0)),
        Vector(Cell.Int32(5), Cell.Float64(45.0)),
        Vector(Cell.Int32(6), Cell.Float64(50.0)),
      ),
      tables,
    )
  }

  "avg rows between unbounded preceding and current row partitioned" should "match DuckDB" in {
    val sql =
      "select id, avg(v) over (partition by g order by id rows between unbounded preceding and current row) as a " +
        "from frames order by id"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Float64(10.0)),
        Vector(Cell.Int32(2), Cell.Float64(10.0)),
        Vector(Cell.Int32(3), Cell.Float64(20.0)),
        Vector(Cell.Int32(4), Cell.Float64(40.0)),
        Vector(Cell.Int32(5), Cell.Float64(45.0)),
        Vector(Cell.Int32(6), Cell.Float64(45.0)),
      ),
      tables,
    )
  }

  "min rows between 1 preceding and 1 following" should "match DuckDB" in {
    val sql =
      "select id, min(v) over (order by id rows between 1 preceding and 1 following) as m " +
        "from frames order by id"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(10)),
        Vector(Cell.Int32(3), Cell.Int32(30)),
        Vector(Cell.Int32(4), Cell.Int32(30)),
        Vector(Cell.Int32(5), Cell.Int32(40)),
        Vector(Cell.Int32(6), Cell.Int32(50)),
      ),
      tables,
    )
  }

  "max rows between 1 preceding and current row" should "match DuckDB" in {
    val sql =
      "select id, max(v) over (order by id rows between 1 preceding and current row) as m " +
        "from frames order by id"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(10)),
        Vector(Cell.Int32(3), Cell.Int32(30)),
        Vector(Cell.Int32(4), Cell.Int32(40)),
        Vector(Cell.Int32(5), Cell.Int32(50)),
        Vector(Cell.Int32(6), Cell.Int32(50)),
      ),
      tables,
    )
  }

  "min rows between unbounded preceding and current row partitioned" should "match DuckDB" in {
    val sql =
      "select id, min(v) over (partition by g order by id rows between unbounded preceding and current row) as m " +
        "from frames order by id"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(10)),
        Vector(Cell.Int32(3), Cell.Int32(10)),
        Vector(Cell.Int32(4), Cell.Int32(40)),
        Vector(Cell.Int32(5), Cell.Int32(40)),
        Vector(Cell.Int32(6), Cell.Int32(40)),
      ),
      tables,
    )
  }

  "max rows between current row and unbounded following" should "match DuckDB" in {
    val sql =
      "select id, max(v) over (order by id rows between current row and unbounded following) as m " +
        "from frames order by id"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Int32(50)),
        Vector(Cell.Int32(2), Cell.Int32(50)),
        Vector(Cell.Int32(3), Cell.Int32(50)),
        Vector(Cell.Int32(4), Cell.Int32(50)),
        Vector(Cell.Int32(5), Cell.Int32(50)),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      tables,
    )
  }

  "sum rows between 1 preceding and 1 following" should "match DuckDB" in {
    val sql =
      "select id, sum(v) over (order by id rows between 1 preceding and 1 following) as s " +
        "from frames order by id"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Int64(10)),
        Vector(Cell.Int32(2), Cell.Int64(40)),
        Vector(Cell.Int32(3), Cell.Int64(70)),
        Vector(Cell.Int32(4), Cell.Int64(120)),
        Vector(Cell.Int32(5), Cell.Int64(90)),
        Vector(Cell.Int32(6), Cell.Int64(50)),
      ),
      tables,
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "frames" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
          WideInput.ints("g", Array(1, 1, 1, 2, 2, 2)),
          WideInput.nullableInts(
            "v",
            Array(10, 0, 30, 40, 50, 0),
            Array(true, false, true, true, true, false),
          ),
        ),
        1,
      ),
    )
