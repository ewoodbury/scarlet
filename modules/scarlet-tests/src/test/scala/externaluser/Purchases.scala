package externaluser

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.Cell
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * The README Purchases example and one SQL query, written from a package outside
 * `com.ewoodbury.scarlet`, so the public API must compile and run for an external caller.
 */
class TestExternalUser extends AnyFunSuite with Matchers:

  test("the README Purchases example compiles and runs outside the scarlet packages") {
    val orders = Dataset.from(
      Seq(
        "ada" -> 40,
        "ada" -> 15,
        "grace" -> 20,
        "grace" -> 80,
        "linus" -> 5,
      ),
    )

    val totals = orders
      .filter { case (_, amount) => amount >= 10 }
      .map { case (customer, amount) => customer -> amount.toLong }
      .reduceByKey(_ + _)

    val loyal = totals.filter { case (_, spent) => spent >= 50 }

    loyal.collect().toSeq.sortBy(_._1) shouldBe Seq("ada" -> 55L, "grace" -> 100L)
    loyal.map { case (_, spent) => spent }.sum shouldBe 155L
  }

  test("a SQL query over wide rows compiles and runs outside the scarlet packages") {
    val sales = Dataset.fromColumns(
      Vector(
        Column.utf8("customer", Array("ada", "grace", "ada")),
        Column.int64("amount", Array(40L, 20L, 15L)),
      ),
    )
    Sql.run(
      "select customer, sum(amount) as spent from sales group by customer order by customer",
      Map("sales" -> sales),
    ) match
      case QueryResult.Rows(rows) =>
        rows.collect().toList.map(_.cells) shouldBe List(
          Vector(Cell.Utf8("ada"), Cell.Int64(55L)),
          Vector(Cell.Utf8("grace"), Cell.Int64(20L)),
        )
      case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
      case QueryResult.Value(None, _) => fail("expected a scalar value")
  }
