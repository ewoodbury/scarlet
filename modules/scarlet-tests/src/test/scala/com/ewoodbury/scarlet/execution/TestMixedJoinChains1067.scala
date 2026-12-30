package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1067: three- and four-table join chains mixing inner, left and full joins,
 * self-joins, filters referencing several tables, and GROUP BY over the result, against the DuckDB
 * oracle through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB
 * oracle). Keys include NULLs, duplicates, and unmatched values on both sides. FULL JOIN is
 * refused by name; those pins record DuckDB's expected rows.
 */
final class TestMixedJoinChains1067 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def tbl(
      keyName: String,
      valName: String,
      k: Array[Int],
      present: Array[Boolean],
      v: Array[Int],
  ): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(keyName, k, present),
        WideInput.nullableInts(valName, v, Array.fill(k.length)(true)),
      ),
      2,
    )

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> tbl(
      "ak",
      "av",
      Array(1, 2, 0, 3, 1),
      Array(true, true, false, true, true),
      Array(10, 20, 30, 40, 50),
    ),
    "b" -> tbl(
      "bk",
      "bv",
      Array(1, 1, 0, 4),
      Array(true, true, false, true),
      Array(100, 200, 300, 400),
    ),
    "c" -> tbl(
      "ck",
      "cv",
      Array(2, 3, 0, 5),
      Array(true, true, false, true),
      Array(1000, 2000, 3000, 4000),
    ),
    "d" -> tbl("dk", "dv", Array(3, 4, 0, 6), Array(true, true, false, true), Array(7, 8, 9, 10)),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("ek", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("ev", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      2,
    ),
  )

  "an inner chain of three" should "publish only keys present in all three tables" in {
    val _ = agreePaths(
      "select a.ak, a.av, b.bv, c.cv from a join b on a.ak = b.bk join c on a.ak = c.ck order by a.ak, b.bv, c.cv",
      List.empty,
      tables,
    )
  }

  "an inner chain through a self-join" should "match on the shared key" in {
    val _ = agreePaths(
      "select a.ak, b.bv, y.av from a join b on a.ak = b.bk join a y on b.bk = y.ak order by a.ak, b.bv, y.av",
      List(
        Vector(Cell.Int32(1), Cell.Int32(100), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(100), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(100), Cell.Int32(50)),
        Vector(Cell.Int32(1), Cell.Int32(100), Cell.Int32(50)),
        Vector(Cell.Int32(1), Cell.Int32(200), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(200), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(200), Cell.Int32(50)),
        Vector(Cell.Int32(1), Cell.Int32(200), Cell.Int32(50)),
      ),
      tables,
    )
  }

  "a left chain of three" should "null-extend the unmatched right sides" in {
    val _ = agreePaths(
      "select a.ak, b.bv, c.cv from a left join b on a.ak = b.bk left join c on a.ak = c.ck order by a.ak, b.bv, c.cv",
      List(
        Vector(Cell.Int32(1), Cell.Int32(100), Cell.Null),
        Vector(Cell.Int32(1), Cell.Int32(100), Cell.Null),
        Vector(Cell.Int32(1), Cell.Int32(200), Cell.Null),
        Vector(Cell.Int32(1), Cell.Int32(200), Cell.Null),
        Vector(Cell.Int32(2), Cell.Null, Cell.Int32(1000)),
        Vector(Cell.Int32(3), Cell.Null, Cell.Int32(2000)),
        Vector(Cell.Null, Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "an inner join followed by a left join" should "keep the inner matches" in {
    val _ = agreePaths(
      "select a.ak, b.bv, c.cv from a join b on a.ak = b.bk left join c on a.ak = c.ck order by a.ak, b.bv, c.cv",
      List(
        Vector(Cell.Int32(1), Cell.Int32(100), Cell.Null),
        Vector(Cell.Int32(1), Cell.Int32(100), Cell.Null),
        Vector(Cell.Int32(1), Cell.Int32(200), Cell.Null),
        Vector(Cell.Int32(1), Cell.Int32(200), Cell.Null),
      ),
      tables,
    )
  }

  "a left join followed by an inner join" should "drop the unmatched left rows" in {
    val _ = agreePaths(
      "select a.ak, b.bv, c.cv from a left join b on a.ak = b.bk join c on a.ak = c.ck order by a.ak, b.bv, c.cv",
      List(
        Vector(Cell.Int32(2), Cell.Null, Cell.Int32(1000)),
        Vector(Cell.Int32(3), Cell.Null, Cell.Int32(2000)),
      ),
      tables,
    )
  }

  "an inner chain of four" should "publish only keys present in all four tables" in {
    val _ = agreePaths(
      "select a.ak, a.av, b.bv, c.cv, d.dv from a join b on a.ak = b.bk join c on a.ak = c.ck join d on a.ak = d.dk order by a.ak, b.bv, c.cv, d.dv",
      List.empty,
      tables,
    )
  }

  "a left chain of four" should "null-extend every unmatched side" in {
    val _ = agreePaths(
      "select a.ak, b.bv, c.cv, d.dv from a left join b on a.ak = b.bk left join c on a.ak = c.ck left join d on a.ak = d.dk order by a.ak, b.bv, c.cv, d.dv",
      List(
        Vector(Cell.Int32(1), Cell.Int32(100), Cell.Null, Cell.Null),
        Vector(Cell.Int32(1), Cell.Int32(100), Cell.Null, Cell.Null),
        Vector(Cell.Int32(1), Cell.Int32(200), Cell.Null, Cell.Null),
        Vector(Cell.Int32(1), Cell.Int32(200), Cell.Null, Cell.Null),
        Vector(Cell.Int32(2), Cell.Null, Cell.Int32(1000), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null, Cell.Int32(2000), Cell.Int32(7)),
        Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "an inner chain with filters on several tables" should "keep only rows passing every filter" in {
    val _ = agreePaths(
      "select a.ak, b.bv, c.cv from a join b on a.ak = b.bk join c on a.ak = c.ck where a.av > 10 and b.bv > 100 order by a.ak, b.bv",
      List.empty,
      tables,
    )
  }

  "GROUP BY over a left join" should "count the joined rows per key" in {
    val _ = agreePaths(
      "select a.ak, count(*) from a left join b on a.ak = b.bk group by a.ak order by a.ak",
      List(
        Vector(Cell.Int32(1), Cell.Int64(4)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "sum over a left join" should "be NULL for unmatched keys" in {
    val _ = agreePaths(
      "select a.ak, count(*), sum(b.bv) from a left join b on a.ak = b.bk group by a.ak order by a.ak",
      List(
        Vector(Cell.Int32(1), Cell.Int64(4), Cell.Int64(600)),
        Vector(Cell.Int32(2), Cell.Int64(1), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int64(1), Cell.Null),
        Vector(Cell.Null, Cell.Int64(1), Cell.Null),
      ),
      tables,
    )
  }

  "sum over a two-step left chain" should "be NULL where the second side is unmatched" in {
    val _ = agreePaths(
      "select a.ak, count(*), sum(c.cv) from a left join b on a.ak = b.bk left join c on a.ak = c.ck group by a.ak order by a.ak",
      List(
        Vector(Cell.Int32(1), Cell.Int64(4), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int64(1), Cell.Int64(1000)),
        Vector(Cell.Int32(3), Cell.Int64(1), Cell.Int64(2000)),
        Vector(Cell.Null, Cell.Int64(1), Cell.Null),
      ),
      tables,
    )
  }

  "a self-join" should "match each row against its key twins" in {
    val _ = agreePaths(
      "select x.ak, y.av from a x join a y on x.ak = y.ak order by x.ak, y.av",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(50)),
        Vector(Cell.Int32(1), Cell.Int32(50)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(40)),
      ),
      tables,
    )
  }

  "a left join against an empty table" should "null-extend every row" in {
    val _ = agreePaths(
      "select a.ak, e.ev from a left join empty e on a.ak = e.ek order by a.ak",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "an inner join against an empty table" should "publish nothing" in {
    val _ = agreePaths(
      "select a.ak, e.ev from a join empty e on a.ak = e.ek order by a.ak",
      List.empty,
      tables,
    )
  }

  "a left join followed by inner joins" should "keep only the fully matched rows" in {
    val _ = agreePaths(
      "select a.ak, b.bv, c.cv, d.dv from a left join b on a.ak = b.bk join c on a.ak = c.ck join d on a.ak = d.dk order by a.ak, b.bv, c.cv, d.dv",
      List(Vector(Cell.Int32(3), Cell.Null, Cell.Int32(2000), Cell.Int32(7))),
      tables,
    )
  }

  "GROUP BY with HAVING over an inner join" should "keep only groups passing the filter" in {
    val _ = agreePaths(
      "select a.ak, count(*) from a join b on a.ak = b.bk group by a.ak having count(*) > 1 order by a.ak",
      List(Vector(Cell.Int32(1), Cell.Int64(4))),
      tables,
    )
  }

  "a full chain of three" should "be refused by name" in {
    // DuckDB: (1,100,Null)x2, (1,200,Null)x2, (2,Null,1000), (3,Null,2000),
    // (Null,300,Null), (Null,400,Null), (Null,Null,3000), (Null,Null,4000), (Null,Null,Null).
    refused(
      "select a.ak, b.bv, c.cv from a full join b on a.ak = b.bk full join c on a.ak = c.ck order by a.ak, b.bv, c.cv",
      "JOIN is not supported",
      tables,
    )
  }

  "a full join against an empty table" should "be refused by name" in {
    // DuckDB: (1,Null)x2, (2,Null), (3,Null), (Null,Null).
    refused(
      "select a.ak, e.ev from a full join empty e on a.ak = e.ek order by a.ak",
      "JOIN is not supported",
      tables,
    )
  }
