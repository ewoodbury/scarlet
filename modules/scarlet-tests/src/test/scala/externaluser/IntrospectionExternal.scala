package externaluser

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.WideInput
import com.ewoodbury.scarlet.sql.Sql

/**
 * The introspection surface from a package outside `com.ewoodbury.scarlet`: `explain` on a typed
 * collection and on a SQL statement describes the plan and the path without running anything, and
 * the measured actions return the same results as the plain actions, with metrics from their own
 * sink.
 */
class TestExternalUserIntrospection extends AnyFunSuite with Matchers:

  test("explain describes a typed plan and runs no user function") {
    val ran = AtomicInteger(0)
    val orders = DistCollection(Seq(1, 2, 3, 4), 2).map { value =>
      val _ = ran.incrementAndGet()
      value + 1
    }
    val described = orders.explain()
    described should include("plan:")
    described should include("path:")
    ran.get() shouldBe 0
  }

  test("explain is deterministic across calls") {
    val rows = sales
    rows.explain() shouldBe rows.explain()
  }

  test("Sql.explain describes a SQL query without running it") {
    val described = Sql.explain("select id, amount from sales where amount > 5", salesTables)
    described should include("plan:")
    described should include("path: columnar")
    described should include("physical:")
  }

  test("a measured collect returns the same rows as a plain collect, with metrics") {
    val orders = DistCollection(Seq(1, 2, 3, 4, 5), 2).map(_ * 2)
    val measured = orders.collectMeasured()
    measured.result.toSeq shouldBe orders.collect().toSeq
    measured.metrics.outputRows shouldBe Some(5L)
    measured.metrics.publishedBatches should be > 0L
    measured.metrics.spillFileCount shouldBe 0L
    measured.metrics.spillByteCount shouldBe 0L
    measured.metrics.wallTime.toNanos should be > 0L
  }

  test("a measured count matches the plain count and reports no output rows") {
    val orders = DistCollection(Seq(1, 2, 3, 4, 5), 2)
    val measured = orders.countMeasured()
    measured.result shouldBe orders.count()
    measured.metrics.outputRows.isEmpty shouldBe true
  }

  private def sales: DistCollection[com.ewoodbury.scarlet.core.WideRow] = salesTables("sales")

  private def salesTables: Map[String, DistCollection[com.ewoodbury.scarlet.core.WideRow]] =
    Map(
      "sales" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3)),
          WideInput.ints("amount", Array(10, 20, 30)),
        ),
        2,
      ),
    )
