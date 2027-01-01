package externaluser

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.Cell
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** A zero-count interval leaves the date or timestamp unchanged, for every unit (1558). */
class ZeroInterval1558 extends AnyFunSuite with Matchers:

  private val tables = Map(
    "t" -> Dataset.fromColumns(Vector(Column.int32("id", Array(1)))),
  )

  private def first(sql: String): Cell =
    Sql.run(sql, tables) match
      case QueryResult.Rows(found) =>
        found.collect().toList match
          case List(row) =>
            row.cells match
              case Vector(cell) => cell
              case other => fail(s"expected one cell for $sql, got $other")
          case other => fail(s"expected one row for $sql, got $other")
      case other => fail(s"expected rows for $sql, got $other")

  test("zero interval on a date, every unit") {
    for unit <- Vector("day", "month", "year") do
      first(s"select cast('2024-01-31' as date) + interval 0 $unit from t") shouldBe Cell.Date(
        19753,
      )
      first(s"select cast('2024-01-31' as date) - interval 0 $unit from t") shouldBe Cell.Date(
        19753,
      )
    // A sub-day interval on a date is a timestamp at midnight, as in DuckDB.
    for unit <- Vector("hour", "minute", "second") do
      first(s"select cast('2024-01-31' as date) + interval 0 $unit from t") shouldBe
        Cell.Timestamp(1_706_659_200_000_000L)
      first(s"select cast('2024-01-31' as date) - interval 0 $unit from t") shouldBe
        Cell.Timestamp(1_706_659_200_000_000L)
    first("select cast('2024-01-31' as date) + interval '0 month' from t") shouldBe Cell.Date(
      19753,
    )
  }

  test("zero interval on a timestamp, every unit") {
    for unit <- Vector("day", "month", "year", "hour", "minute", "second") do
      first(s"select cast('2024-01-31 12:34:56' as timestamp) + interval 0 $unit from t") shouldBe
        Cell.Timestamp(1_706_704_496_000_000L)
      first(s"select cast('2024-01-31 12:34:56' as timestamp) - interval 0 $unit from t") shouldBe
        Cell.Timestamp(1_706_704_496_000_000L)
  }

  test("nonzero intervals still shift") {
    first("select cast('2024-01-31' as date) + interval 1 month from t") shouldBe Cell.Date(
      19782,
    )
    first("select cast('2024-01-31 12:34:56' as timestamp) + interval 1 hour from t") shouldBe
      Cell.Timestamp(1_706_708_096_000_000L)
  }
