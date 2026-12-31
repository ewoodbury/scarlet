package externaluser

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset, ScarletEngine}
import com.ewoodbury.scarlet.core.{Cell, EngineOptions}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * The public engine options from a package outside `com.ewoodbury.scarlet`: the default stays four
 * threads, a non-positive thread count is rejected, and 1, 2 and 16 threads give the same rows.
 */
class TestExternalUserEngineOptions extends AnyFunSuite with Matchers:

  test("the default stays four threads and a non-positive count is rejected") {
    EngineOptions().threads shouldBe 4
    EngineOptions(threads = 1).threads shouldBe 1
    an[IllegalArgumentException] should be thrownBy EngineOptions(threads = 0)
    an[IllegalArgumentException] should be thrownBy EngineOptions(threads = -2)
  }

  test("1, 2 and 16 threads give the same rows") {
    val rows = Array.tabulate(4096)(index => (index % 37, index % 11))
    val table = Dataset.fromColumns(
      Vector(
        Column.int32("k", rows.map(_._1)),
        Column.int32("v", rows.map(_._2)),
      ),
    )
    def grouped(threads: Int): Vector[(Int, Long)] =
      val engine = ScarletEngine.create(EngineOptions(threads = threads))
      try
        engine.scoped(
          Sql.run("select k, sum(v) as total from t group by k order by k", Map("t" -> table)),
        ) match
          case QueryResult.Rows(result) =>
            engine.collect(result).toVector.map { row =>
              row.cells.toList match
                case List(Cell.Int32(key), Cell.Int64(total)) => (key, total)
                case other => fail(s"unexpected row $other")
            }
          case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
          case QueryResult.Value(None, _) => fail("expected rows, got NULL")
      finally engine.close()
    val expected = grouped(1)
    expected should have size 37L
    grouped(2) shouldBe expected
    grouped(16) shouldBe expected
  }
