package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 935: windows over joins. ROW_NUMBER, RANK, SUM and LAG over inner and left joins,
 * PARTITION BY a joined column, ORDER BY with nulls, and a filter after the window. Every query
 * runs through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB
 * oracle). Orders 3 and 5 exercise the null cases: order 3 has a null amount, order 5 a null
 * customer key.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
final class TestWindowOverJoin935 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "customers" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("cid", Array(1, 2, 3, 4)),
        WideInput.strings("region", Array("eu", "us", "eu", "us")),
      ),
      1,
    ),
    "orders" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
        WideInput.nullableInts(
          "cid",
          Array(1, 1, 2, 3, 0, 4),
          Array(true, true, true, true, false, true),
        ),
        WideInput.nullableInts(
          "amount",
          Array(10, 20, 0, 40, 50, 60),
          Array(true, true, false, true, true, true),
        ),
        WideInput.ints("qty", Array(1, 2, 3, 4, 5, 6)),
      ),
      1,
    ),
  )

  "row_number" should "number inside the joined region on an inner join" in {
    val _ = agreePaths(
      "select o.id, c.region, row_number() over (partition by c.region order by o.id) as r " +
        "from orders o join customers c on o.cid = c.cid order by o.id",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("eu"), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Utf8("eu"), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Utf8("us"), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Utf8("eu"), Cell.Int64(3)),
        Vector(Cell.Int32(6), Cell.Utf8("us"), Cell.Int64(2)),
      ),
      tables,
    )
  }

  "rank" should "rank inside the joined region on a left join, null region alone" in {
    val _ = agreePaths(
      "select o.id, c.region, rank() over (partition by c.region order by o.id) as r " +
        "from orders o left join customers c on o.cid = c.cid order by o.id",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("eu"), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Utf8("eu"), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Utf8("us"), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Utf8("eu"), Cell.Int64(3)),
        Vector(Cell.Int32(5), Cell.Null, Cell.Int64(1)),
        Vector(Cell.Int32(6), Cell.Utf8("us"), Cell.Int64(2)),
      ),
      tables,
    )
  }

  "sum" should "accumulate qty inside the joined region on an inner join" in {
    val _ = agreePaths(
      "select o.id, sum(o.qty) over (partition by c.region order by o.id rows between " +
        "unbounded preceding and current row) as s from orders o join customers c on " +
        "o.cid = c.cid order by o.id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(3)),
        Vector(Cell.Int32(3), Cell.Int64(3)),
        Vector(Cell.Int32(4), Cell.Int64(7)),
        Vector(Cell.Int32(6), Cell.Int64(9)),
      ),
      tables,
    )
  }

  "lag" should "carry the previous qty inside the joined region on a left join" in {
    val _ = agreePaths(
      "select o.id, lag(o.qty) over (partition by c.region order by o.id) as p " +
        "from orders o left join customers c on o.cid = c.cid order by o.id",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int32(1)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Int32(2)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Int32(3)),
      ),
      tables,
    )
  }

  "rank" should "put a null amount last ascending inside the joined region" in {
    val _ = agreePaths(
      "select o.id, rank() over (partition by c.region order by o.amount) as r " +
        "from orders o join customers c on o.cid = c.cid order by o.id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Int64(2)),
        Vector(Cell.Int32(4), Cell.Int64(3)),
        Vector(Cell.Int32(6), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "row_number" should "keep only the first two rows per region after the window" in {
    val _ = agreePaths(
      "select id, r from (select o.id as id, row_number() over (partition by c.region " +
        "order by o.id) as r from orders o join customers c on o.cid = c.cid) as sub " +
        "where r <= 2 order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Int32(6), Cell.Int64(2)),
      ),
      tables,
    )
  }
