package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{Plan, ScarletConf}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Shared int-to-long join helpers for the broadcast/sort-merge and hash-outer suites.
 *
 * A null key does not match. The preserved side keeps it, and the other value is absent. A null
 * long stays null and is not a missing partner.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Product",
    "org.wartremover.warts.Any",
  ),
)
trait IntLongJoinSupport extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  protected enum LongCell:
    case Missing, NullLong
    case Value(n: Long)

  protected val original: ScarletConf = ScarletConf.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ScarletConf.set(original.copy(columnarExecution = true, threadPoolSize = 1))
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(original)
    ()

  protected def widened(keys: Array[Int], values: Array[Int]): DistCollection[(Int, Long)] =
    DistCollection.ofIntPairs(keys, values, 2).mapValues((value: Int) => value.toLong)

  protected def pairs(rows: Seq[(Int, Int)]): DistCollection[(Int, Int)] =
    DistCollection(rows, 1)

  protected def shape(plan: Plan[_]): String =
    ColumnarPlanner.lower(plan).map(_.shape).getOrElse("none")

  protected def shape(collection: DistCollection[_]): String =
    shape(collection.plan)

  protected def columnar(plan: Plan[_]): Seq[Any] =
    ColumnarPlanner
      .tryRun(plan)
      .getOrElse(fail(s"stayed on the row path: $plan"))
      .flatMap(_.data)
      .toList

  protected def columnar[A](collection: DistCollection[A]): Seq[A] =
    columnar(collection.plan).asInstanceOf[Seq[A]]

  protected def row[A](body: => A): A =
    val saved = ScarletConf.get
    try
      ScarletConf.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      ScarletConf.set(saved)
      ScarletRuntime.get.shuffle.clear()

  protected def cell(key: java.lang.Integer, value: java.lang.Integer): (Int, Int) =
    Tuple2(key, value).asInstanceOf[(Int, Int)]

  protected def absentInt: java.lang.Integer = null

  protected def intRef(value: Int): java.lang.Integer = java.lang.Integer.valueOf(value)

  protected def view(rows: Seq[Any]): Seq[(Option[Int], LongCell, LongCell)] =
    rows
      .map { row =>
        val product = row.asInstanceOf[Product]
        val values = product.productElement(1).asInstanceOf[Product]
        (
          optInt(product.productElement(0)),
          longCell(values.productElement(0)),
          longCell(values.productElement(1)),
        )
      }
      .sortBy { cell =>
        (cell._1.getOrElse(Int.MinValue), rank(cell._2), rank(cell._3))
      }

  protected def seen(rows: Seq[Any]): Seq[(Option[Int], LongCell, LongCell)] =
    view(rows)

  private def optInt(value: Any): Option[Int] = value match
    case null => None
    case found: Int => Some(found)
    case other => fail(s"unexpected key $other")

  private def longCell(value: Any): LongCell = value match
    case None => LongCell.Missing
    case Some(inner) => boxed(inner)
    case other => boxed(other)

  private def boxed(value: Any): LongCell = value match
    case null => LongCell.NullLong
    case found: Long => LongCell.Value(found)
    case other => fail(s"unexpected long $other")

  private def rank(cell: LongCell): (Int, Long) = cell match
    case LongCell.Missing => (0, 0L)
    case LongCell.NullLong => (1, 0L)
    case LongCell.Value(n) => (2, n)
