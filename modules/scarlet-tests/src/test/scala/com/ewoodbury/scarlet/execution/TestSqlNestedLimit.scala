package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * Adjacent LIMIT / OFFSET clauses fuse into one skip and one count. A sort between two limits
 * stays in place. Rows match optimize off, the row path, and DuckDB.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlNestedLimit extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def same(sql: String, expected: List[Vector[Cell]]): String =
    agreePaths(sql, expected, tables)

  private def ints(values: Int*): List[Vector[Cell]] =
    values.toList.map(v => Vector(Cell.Int32(v)))

  // ids 1..8
  "a limit over a derived limit" should "keep the tighter count under one limit" in {
    val sql = "select id from (select id from ids order by id limit 5) t limit 3"
    same(sql, ints(1, 2, 3)) shouldBe "WideLimit(WideSort(Scan))"
  }

  it should "add the offsets into one skip" in {
    val sql =
      "select id from (select id from ids order by id limit 5 offset 2) t limit 3 offset 1"
    same(sql, ints(4, 5, 6)) shouldBe "WideLimit(3,WideSort(Scan))"
  }

  it should "keep both limits when a new order sits between them" in {
    val sql =
      "select id from (select id from ids order by id limit 5) t order by id desc limit 3"
    same(sql, ints(5, 4, 3)) shouldBe "WideLimit(WideSort(WideLimit(WideSort(Scan))))"
  }

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "ids" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8))),
        1,
      ),
    )
