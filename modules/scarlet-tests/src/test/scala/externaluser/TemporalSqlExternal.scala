package externaluser

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** DATE and TIMESTAMP SQL from a package outside `com.ewoodbury.scarlet`. */
class TemporalSqlExternal extends AnyFunSuite with Matchers:

  test("a date column matches a literal, a between, and an in list") {
    val rows = Dataset.fromColumns(
      Vector(
        Column.int32("id", Array(1, 2, 3, 4)),
        Column.nullableDate("d", Array(0, 5, -2, 0), Array(true, true, true, false)),
      ),
    )
    val tables = Map("t" -> rows)
    cells("select id from t where d = '1970-01-06' order by id", tables) shouldBe List(
      Vector(Cell.Int32(2)),
    )
    cells(
      "select id from t where d between '1970-01-01' and '1970-01-06' order by id",
      tables,
    ) shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
    cells("select id from t where d in ('1970-01-01', '1970-01-06') order by id", tables) shouldBe
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
    cells("select id from t where d > '1970-01-05' order by id", tables) shouldBe List(
      Vector(Cell.Int32(2)),
    )
  }

  test("a timestamp column matches a fractional literal and casts to text") {
    val rows = Dataset.fromColumns(
      Vector(
        Column.int32("id", Array(1, 2, 3)),
        Column.timestamp("ts", Array(2L, 1_500_000L, -500_000L)),
        Column.utf8("s", Array("1970-01-02", "1969-12-31", "2020-01-02")),
      ),
    )
    val tables = Map("t" -> rows)
    cells("select id from t where ts = '1970-01-01T00:00:01.500000' order by id", tables) shouldBe
      List(Vector(Cell.Int32(2)))
    cells("select cast(s as date) as d from t order by id", tables) shouldBe List(
      Vector(Cell.Date(1)),
      Vector(Cell.Date(-1)),
      Vector(Cell.Date(18263)),
    )
    cells("select id, cast(ts as varchar) as txt from t order by id", tables) shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("1970-01-01T00:00:00.000002")),
      Vector(Cell.Int32(2), Cell.Utf8("1970-01-01T00:00:01.500000")),
      Vector(Cell.Int32(3), Cell.Utf8("1969-12-31T23:59:59.500000")),
    )
  }

  test("a temporal column orders, groups, and joins") {
    val rows = Dataset.fromColumns(
      Vector(
        Column.int32("id", Array(1, 2, 3)),
        Column.date("d", Array(5, 4, 5)),
      ),
    )
    val keys = Dataset.fromColumns(
      Vector(Column.date("k", Array(5, 4))),
    )
    val tables = Map("t" -> rows, "keys" -> keys)
    cells("select id from t order by d, id", tables) shouldBe List(
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(3)),
    )
    cells("select d, count(*) as c from t group by d order by d", tables) shouldBe List(
      Vector(Cell.Date(4), Cell.Int64(1)),
      Vector(Cell.Date(5), Cell.Int64(2)),
    )
    cells("select t.id from t join keys on t.d = keys.k order by t.id", tables) shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
  }

  test("a time column matches a literal, a between, casts, and formats") {
    val rows = Dataset.fromColumns(
      Vector(
        Column.int32("id", Array(1, 2, 3, 4)),
        Column.nullableTime(
          "t",
          Array(0L, 3_723_000_000L, 86_399_999_999L, 0L),
          Array(true, true, true, false),
        ),
        Column.utf8("s", Array("01:02:03", "23:59:59.999999", "00:00:00.5", "12:00:00")),
      ),
    )
    val tables = Map("clocks" -> rows)
    cells("select id from clocks where t = '01:02:03' order by id", tables) shouldBe List(
      Vector(Cell.Int32(2)),
    )
    cells(
      "select id from clocks where t between '00:00:00' and '01:02:03' order by id",
      tables,
    ) shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
    cells(
      "select id from clocks where t in ('00:00:00', '23:59:59.999999') order by id",
      tables,
    ) shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3)))
    cells("select id, cast(s as time) as c from clocks order by id", tables) shouldBe List(
      Vector(Cell.Int32(1), Cell.Time(3_723_000_000L)),
      Vector(Cell.Int32(2), Cell.Time(86_399_999_999L)),
      Vector(Cell.Int32(3), Cell.Time(500_000L)),
      Vector(Cell.Int32(4), Cell.Time(43_200_000_000L)),
    )
    cells("select id, cast(t as varchar) as txt from clocks order by id", tables) shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("00:00:00")),
      Vector(Cell.Int32(2), Cell.Utf8("01:02:03")),
      Vector(Cell.Int32(3), Cell.Utf8("23:59:59.999999")),
      Vector(Cell.Int32(4), Cell.Null),
    )
  }

  private def cells(
      sql: String,
      tables: Map[String, Dataset[Row]],
  ): List[Vector[Cell]] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(found) => found.collect().toList.map(_.cells)
      case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
      case QueryResult.Value(None, _) => fail("expected a scalar value")
