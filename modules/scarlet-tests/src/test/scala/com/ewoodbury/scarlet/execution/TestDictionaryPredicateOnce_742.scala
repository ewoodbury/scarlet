package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/**
 * `Utf8Pipeline` filter-only patterns decide a dictionary entry once per batch, not once per row.
 * The predicate count is the observable: a small dictionary over a long range must be evaluated
 * once per entry (plus one shared decision for holes), and the survivors must match the
 * per-row result.
 */
final class TestDictionaryPredicateOnce_742 extends AnyFlatSpec with Matchers:

  private def batchOf(column: DictUtf8Column): ColumnBatch =
    new ColumnBatch(Vector(column.logicalType), Vector(column), column.length)

  private def texts(batch: ColumnBatch): Vector[Option[String]] =
    batch.columns.iterator.next() match
      case column: DictUtf8Column =>
        Vector.range(0, batch.length).map { row =>
          if column.validity.isValid(row) then Some(column.dictionary(column.codes(row)))
          else None
        }
      case other =>
        throw new IllegalStateException(s"expected a dictionary column, got $other")

  private def counting(calls: AtomicInteger, keep: String => Boolean): ColumnKernel.Utf8Predicate =
    new ColumnKernel.Utf8Predicate:
      def apply(value: String): Boolean =
        calls.incrementAndGet()
        keep(value)

  it should "evaluate a filter once per dictionary entry on a dense range" in {
    val column = DictUtf8Column.fromIterable(Vector.fill(20)("keep") ++ Vector.fill(10)("drop"))
    val calls = new AtomicInteger(0)
    val out = Utf8Pipeline.FF(
      Morsel(batchOf(column), 0, column.length),
      counting(calls, _ == "keep"),
      counting(new AtomicInteger(0), _ => true),
    )
    calls.get() shouldBe 2
    out.length shouldBe 20
    texts(out) shouldBe Vector.fill(20)(Some("keep"))
  }

  it should "share one hole decision and one decision per entry on a sparse range" in {
    val column =
      DictUtf8Column.fromNullable(
        Vector(Some("keep"), None, Some("drop"), None, Some("keep"), Some("drop")),
      )
    val calls = new AtomicInteger(0)
    val out = Utf8Pipeline.FF(
      Morsel(batchOf(column), 0, column.length),
      counting(calls, _ == "keep"),
      counting(new AtomicInteger(0), _ => true),
    )
    calls.get() shouldBe 3
    texts(out) shouldBe Vector(Some("keep"), Some("keep"))
  }

  it should "keep a hole when the predicate accepts the empty cell" in {
    val column =
      DictUtf8Column.fromNullable(
        Vector(Some("drop"), None, Some("drop"), None, Some("drop")),
      )
    val calls = new AtomicInteger(0)
    val out = Utf8Pipeline.FF(
      Morsel(batchOf(column), 0, column.length),
      counting(calls, value => value == null),
      counting(new AtomicInteger(0), _ => true),
    )
    calls.get() shouldBe 2
    texts(out) shouldBe Vector(None, None)
  }

  it should "fall back to per-row evaluation when the dictionary covers the range" in {
    val column = DictUtf8Column.fromIterable(Seq("a", "b", "c", "d"))
    val calls = new AtomicInteger(0)
    val out = Utf8Pipeline.FF(
      Morsel(batchOf(column), 0, column.length),
      counting(calls, _ == "b"),
      counting(new AtomicInteger(0), _ => true),
    )
    calls.get() shouldBe 4
    texts(out) shouldBe Vector(Some("b"))
  }
