package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * A scalar arm of UNION, INTERSECT, or EXCEPT is one row of that long. DISTINCT drops a repeated
 * total; ALL keeps both copies.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlSetScalar extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def same(sql: String, expected: List[Vector[Cell]]): String =
    agreePaths(sql, expected, tables)

  "a union of counts" should "keep one copy of the total" in {
    same("select count(*) from t union select count(*) from t", List(Vector(Cell.Int64(4L))))
  }

  "a union all of counts" should "keep both copies" in {
    same(
      "select count(*) from t union all select count(*) from t",
      List(Vector(Cell.Int64(4L)), Vector(Cell.Int64(4L))),
    )
  }

  "a union of different counts" should "keep both totals in order" in {
    same(
      "select count(*) as n from t union select count(*) from dups order by n",
      List(Vector(Cell.Int64(4L)), Vector(Cell.Int64(7L))),
    )
  }

  "an intersect of counts" should "keep the shared total" in {
    same("select count(*) from t intersect select count(*) from t", List(Vector(Cell.Int64(4L))))
  }

  "an except of different counts" should "keep the left total" in {
    same("select count(*) from t except select count(*) from dups", List(Vector(Cell.Int64(4L))))
  }

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 3, 4))),
        1,
      ),
      "dups" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 1, 2, 2, 2, 3, 3))),
        1,
      ),
    )
