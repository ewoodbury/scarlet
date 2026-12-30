package externaluser

import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.locks.LockSupport
import java.util.concurrent.{CancellationException, TimeUnit, TimeoutException}

import scala.concurrent.duration.{FiniteDuration, MILLISECONDS}

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * The public failure categories from outside `com.ewoodbury.scarlet`. Existing catches still
 * match: user and unsupported failures are [[IllegalArgumentException]]s, cancellation is a
 * [[java.util.concurrent.CancellationException]], and a query timeout is a
 * [[java.util.concurrent.TimeoutException]]. A plain timeout that Scarlet did not fire stays
 * retryable.
 *
 * `NonRetryable` and `ElemKind` are `private[scarlet]` (assignment 1244): this package cannot name
 * either type, and the failures above are classified through the public `ScarletException`
 * categories only. That this file compiles from `externaluser` is the check — naming a hidden type
 * here fails compilation.
 */
class ErrorsExternal extends AnyFunSuite with Matchers:

  private def sales: Dataset[Row] =
    Dataset.fromColumns(
      Vector(
        Column.int32("id", Array(1, 2, 3)),
        Column.int32("amount", Array(10, 20, 30)),
      ),
    )

  test("failure categories are classified through the public ScarletException types") {
    val thrown = intercept[IllegalArgumentException] {
      Sql.run("", Map.empty[String, Dataset[Row]])
    }
    thrown shouldBe a[ScarletException]
    thrown shouldBe a[ScarletUserException]
    thrown.getClass.getInterfaces.map(_.getName) should contain(
      "com.ewoodbury.scarlet.core.ScarletUserException",
    )
    // No NonRetryable or ElemKind name appears in this file: from `externaluser` neither type
    // can be named, and the public categories above are the only classification available.
  }

  test("an empty statement is a user error and an IllegalArgumentException") {
    val thrown = intercept[IllegalArgumentException] {
      Sql.run("", Map.empty[String, Dataset[Row]])
    }
    thrown shouldBe a[ScarletUserException]
    thrown shouldBe a[ScarletUserFailure]
    thrown shouldBe a[ScarletException]
    thrown.getMessage shouldBe "requirement failed: sql must not be empty"
    an[IllegalArgumentException] should be thrownBy
      Sql.run("", Map.empty[String, Dataset[Row]])
  }

  test("a syntax error is a user error and keeps the parser cause") {
    val thrown = intercept[IllegalArgumentException] {
      Sql.run("select", Map("sales" -> sales))
    }
    thrown shouldBe a[ScarletUserException]
    thrown should not be a[ScarletUnsupportedException]
    Option(thrown.getCause).isDefined shouldBe true
  }

  test("an unsupported statement stays an IllegalArgumentException") {
    val thrown = intercept[IllegalArgumentException] {
      Sql.run("delete from sales", Map("sales" -> sales))
    }
    thrown shouldBe a[ScarletUnsupportedException]
    thrown shouldBe a[ScarletUnsupportedFailure]
    thrown shouldBe a[ScarletException]
    thrown.getMessage shouldBe "DELETE is not supported"
  }

  test("a missing column is a user error, not an unsupported request") {
    val thrown = intercept[IllegalArgumentException] {
      Sql.run("select missing from sales", Map("sales" -> sales))
    }
    thrown shouldBe a[ScarletUserException]
    thrown should not be a[ScarletUnsupportedException]
    thrown.getMessage shouldBe "column missing is not in the table"
  }

  test("an unknown table is a user error") {
    val thrown = intercept[IllegalArgumentException] {
      Sql.run("select id from missing", Map("sales" -> sales))
    }
    thrown shouldBe a[ScarletUserException]
    thrown.getMessage shouldBe "table missing is not registered"
  }

  test("a memory limit is a resource error and the existing exception") {
    val thrown = intercept[MemoryLimitExceededException] {
      Sql.run(
        "select id, sum(amount) as total from sales group by id",
        Map("sales" -> sales),
      ) match
        case QueryResult.Rows(rows) =>
          rows.collect(QueryOptions(memoryLimitBytes = Some(1L)))
        case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
        case QueryResult.Value(None, _) => fail("expected a scalar value")
    }
    thrown shouldBe a[ScarletResourceException]
    thrown shouldBe a[IllegalArgumentException]
    thrown shouldBe a[ScarletException]
    thrown.limitBytes shouldBe 1L
  }

  test("cancellation is the existing CancellationException") {
    val token = CancellationToken()
    token.cancel()
    val thrown = intercept[CancellationException] {
      Dataset.from(Seq(1, 2, 3)).collect(QueryOptions(cancellation = Some(token)))
    }
    thrown shouldBe a[ScarletCancelledException]
    thrown shouldBe a[ScarletCancellationException]
    thrown.getMessage shouldBe "query cancelled"
    an[CancellationException] should be thrownBy
      Dataset.from(Seq(1)).collect(QueryOptions(cancellation = Some(token)))
  }

  test("a query timeout is cancellation and a TimeoutException") {
    val token = CancellationToken()
    val slow = new TableSource:
      val schema: Vector[ColumnField] = Vector(ColumnField("id", ColumnKind.Int32))
      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = projection
        val _ = limit
        new ColumnarCursor:
          private val open = new AtomicBoolean(true)
          def hasNext: Boolean = open.get()
          def next(): ColumnarBatch =
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L)
            while !token.isCancelled && System.nanoTime() < deadline do
              LockSupport.parkNanos(1_000_000L)
            if !token.isCancelled then fail("the query timeout did not fire")
            ColumnarBatch.ofInt32("id", Array(1))
          def close(): Unit =
            val _ = open.set(false)
    val thrown = intercept[TimeoutException] {
      Dataset
        .fromSource(slow)
        .collect(
          QueryOptions(
            timeout = Some(FiniteDuration(50L, MILLISECONDS)),
            cancellation = Some(token),
          ),
        )
    }
    thrown shouldBe a[ScarletCancelledException]
    thrown.getMessage should include("query timed out")
  }
