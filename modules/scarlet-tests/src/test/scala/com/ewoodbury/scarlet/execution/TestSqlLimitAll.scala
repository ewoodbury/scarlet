package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * LIMIT ALL and LIMIT NULL are no cap, matching DuckDB and Postgres. OFFSET still skips. The same
 * binding applies to a set operation.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlLimitAll extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def same(sql: String, expected: List[Vector[Cell]]): String =
    agreePaths(sql, expected, tables)

  private val ids = List(1, 2, 3, 4).map(id => Vector(Cell.Int32(id)))
  private val lastTwo = List(3, 4).map(id => Vector(Cell.Int32(id)))

  "limit all" should "keep every row" in {
    same("select id from t order by id limit all", ids) shouldBe "WideSort(Scan)"
  }

  "limit null" should "keep every row" in {
    same("select id from t order by id limit null", ids) shouldBe "WideSort(Scan)"
  }

  "limit all with an offset" should "skip then keep the rest" in {
    same("select id from t order by id limit all offset 2", lastTwo) shouldBe
      "WideLimit(2,WideSort(Scan))"
  }

  "limit all after a union" should "keep every distinct row" in {
    val sql =
      "select id from t union select id from t order by id limit all"
    same(sql, ids) shouldBe "WideSort(WideDistinct(Union(Scan, Scan)))"
  }

  "limit all offset after a union" should "skip then keep the rest" in {
    val sql =
      "select id from t union select id from t order by id limit all offset 2"
    same(sql, lastTwo) shouldBe "WideLimit(2,WideSort(WideDistinct(Union(Scan, Scan))))"
  }

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 3, 4))),
        1,
      ),
    )
