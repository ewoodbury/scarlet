package com.ewoodbury.scarlet.execution

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{
  BinaryBytes,
  MemoryLimitExceededException,
  QueryOptions,
  Row,
  RowLimitExceededException,
}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Public columnar actions over a lowered wide plan: schema, limits, and the row fallback. */
@SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.SeqApply"))
class TestColumnarActionOutput extends AnyFunSuite with Matchers:

  private def rows(dataset: Dataset[Row], sql: String): Dataset[Row] =
    Sql.run(sql, Map("t" -> dataset)) match
      case QueryResult.Rows(found) => found
      case other => fail(s"expected rows, got $other")

  test("an empty projection keeps its schema and row count") {
    val input = Dataset.fromColumns(
      Vector(
        Column.int32("id", Array(1, 2, 3)),
        Column.utf8("name", Array("a", "b", "c")),
      ),
    )
    val empty = rows(input, "select id, name from t where id > 10")
    val batches = empty.collectColumns()
    batches.flatMap(_.fields.map(_.name)).distinct shouldBe Vector("id", "name")
    batches.map(_.rowCount).sum shouldBe 0L
    empty.collect().toVector shouldBe Vector.empty[Row]
  }

  test("repeated SQL result names keep their disambiguated schema") {
    val input = Dataset.fromColumns(Vector(Column.int32("id", Array(1, 2))))
    val result = rows(input, "select id as x, id as x from t")
    val batches = result.collectColumns()
    batches.flatMap(_.fields.map(_.name)).distinct shouldBe Vector("x", "x2")
    batches.map(_.rowCount).sum shouldBe 2L
  }

  test("collectColumns enforces the result row limit") {
    val input = Dataset.fromColumns(Vector(Column.int32("id", Array.tabulate(100)(identity))))
    val result = rows(input, "select id from t")
    an[RowLimitExceededException] should be thrownBy
      result.collectColumns(QueryOptions(maxResultRows = Some(10)))
    result.collectColumns().map(_.rowCount).sum shouldBe 100
  }

  test("collectColumns charges text and binary result values against the memory limit") {
    val n = 1000
    val repeated = Dataset.fromColumns(
      Vector(Column.utf8("s", Array.fill(n)("abcdefghij"))),
    )
    val distinct = Dataset.fromColumns(
      Vector(Column.utf8("s", Array.tabulate(n)(row => "abcdefghij" + row.toString))),
    )
    val binary = Dataset.fromColumns(
      Vector(Column.binary("b", Array.fill(n)(BinaryBytes(Array.fill[Byte](64)(1))))),
    )
    val limit = QueryOptions(memoryLimitBytes = Some(20000L))
    // One shared dictionary is retained once, so the repeated text fits. Distinct entries do not.
    noException should be thrownBy rows(repeated, "select s from t").collectColumns(limit)
    an[MemoryLimitExceededException] should be thrownBy
      rows(distinct, "select s from t").collectColumns(limit)
    an[MemoryLimitExceededException] should be thrownBy
      rows(binary, "select b from t").collectColumns(limit)
  }

  test("columnar output matches rows after a computed projection and filter") {
    val input = Dataset.fromColumns(
      Vector(
        Column.int32("id", Array.tabulate(10000)(identity)),
        Column.utf8("name", Array.tabulate(10000)(i => s"n$i")),
      ),
    )
    val result = rows(
      input,
      "select id, upper(name) as u, cast(id as double) / 2.0 as half from t where id % 7 = 3",
    )
    val batches = result.collectColumns()
    val fromBatches = batches.flatMap { batch =>
      val ids = batch.ints(0)
      val names = batch.strings(1)
      val present = batch.presence(1)
      val halves = batch.doubles(2)
      (0 until batch.rowCount).map { row =>
        (ids(row), if present(row) then names(row) else null, halves(row))
      }
    }
    fromBatches shouldBe result.collect().toVector.map { row =>
      val id = row.cells(0) match
        case com.ewoodbury.scarlet.core.Cell.Int32(value) => value
        case other => fail(s"unexpected id $other")
      val name = row.cells(1) match
        case com.ewoodbury.scarlet.core.Cell.Utf8(value) => value
        case com.ewoodbury.scarlet.core.Cell.Null => null
        case other => fail(s"unexpected name $other")
      val half = row.cells(2) match
        case com.ewoodbury.scarlet.core.Cell.Float64(value) => value
        case other => fail(s"unexpected half $other")
      (id, name, half)
    }
  }
