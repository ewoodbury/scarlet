package externaluser

import java.util.concurrent.CancellationException
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{
  CancellationToken,
  MemoryLimitExceededException,
  QueryOptions,
  WideInput,
}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * The per-query options API from a package outside `com.ewoodbury.scarlet`: defaults change
 * nothing, a cancelled query fails with [[java.util.concurrent.CancellationException]] without
 * running, an over-limit query fails with [[MemoryLimitExceededException]], and a SQL scalar
 * honors the options it was given.
 */
class TestExternalUserQueryOptions extends AnyFunSuite with Matchers:

  test("collect with default options returns the same results as a plain collect") {
    val orders = Dataset(Seq("ada" -> 40L, "ada" -> 15L, "grace" -> 100L), 2)
    orders.collect(QueryOptions()).toSeq.sorted shouldBe orders.collect().toSeq.sorted
  }

  test("a query cancelled before it starts fails with CancellationException and does no work") {
    val token = CancellationToken()
    token.cancel()
    val ran = AtomicInteger(0)
    val orders = Dataset(Seq(1, 2, 3), 2).map { value =>
      val _ = ran.incrementAndGet()
      value
    }
    an[CancellationException] should be thrownBy
      orders.collect(QueryOptions(cancellation = Some(token)))
    ran.get() shouldBe 0
  }

  test("a query over its memory limit fails with the documented exception") {
    val sales = Dataset.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 2)),
        WideInput.ints("v", Array(1, 2, 3)),
      ),
      2,
    )
    val thrown = intercept[MemoryLimitExceededException] {
      Sql.run("select k, sum(v) as total from sales group by k", Map("sales" -> sales)) match
        case QueryResult.Rows(rows) =>
          rows.collect(QueryOptions(memoryLimitBytes = Some(1L)))
        case QueryResult.Value(value, _) => fail(s"expected rows, got $value")
    }
    thrown.limitBytes shouldBe 1L
    thrown.observedBytes should be > 1L
    thrown.getMessage should include("limit is 1 bytes")
  }

  test("a SQL scalar computed with a cancelled token fails") {
    val sales = Dataset.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.ints("amount", Array(10, 20, 30)),
      ),
      2,
    )
    val token = CancellationToken()
    token.cancel()
    an[CancellationException] should be thrownBy
      Sql.run(
        "select count(*) from sales",
        Map("sales" -> sales),
        QueryOptions(cancellation = Some(token)),
      )
  }

  test("options validate themselves at construction") {
    an[IllegalArgumentException] should be thrownBy QueryOptions(memoryLimitBytes = Some(0L))
    an[IllegalArgumentException] should be thrownBy QueryOptions(spillMaxFiles = Some(0))
  }
