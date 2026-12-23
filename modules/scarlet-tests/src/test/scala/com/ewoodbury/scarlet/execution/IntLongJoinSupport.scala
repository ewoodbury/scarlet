package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.{Assertions, BeforeAndAfterEach, Suite}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.Plan
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Shared int-to-long join helpers for the broadcast/sort-merge and hash-outer suites, plus the
 * family lifecycle and pair-null probes shared by the IntLong and pair-operator twins.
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
trait IntLongJoinSupport
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with RowPathSupport:

  protected enum LongCell:
    case Missing, NullLong
    case Value(n: Long)

  protected val original: EngineConfig = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    EngineConfig.set(original.copy(columnarExecution = true, threadPoolSize = 1))
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(original)
    ()

  protected def widened(keys: Array[Int], values: Array[Int]): Dataset[(Int, Long)] =
    DatasetPlans.ofIntPairs(keys, values, 2).mapValues((value: Int) => value.toLong)

  protected def pairs(rows: Seq[(Int, Int)]): Dataset[(Int, Int)] =
    DatasetPlans.fromIterable(rows, 1)

  protected def shape(plan: Plan[?]): String =
    PhysicalPlanner.lower(plan).map(_.shape).getOrElse("none")

  protected def shape(collection: Dataset[?]): String =
    shape(collection.plan)

  protected def columnar(plan: Plan[?]): Seq[Any] =
    TypedActs
      .tryRun(plan)
      .getOrElse(fail(s"stayed on the row path: $plan"))
      .flatMap(_.data)
      .toList

  protected def columnar[A](collection: Dataset[A]): Seq[A] =
    columnar(collection.plan).asInstanceOf[Seq[A]]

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

/**
 * Lifecycle and pair-null probes shared by the IntLong and pair-operator twin suites.
 *
 * The lifecycle is the family's columnar conf over the snapshot conf, with the shuffle cleared
 * before each test. The probes read boxed pair components without assuming a present key or value:
 * a null key stays null and a null value stays null.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Product",
    "org.wartremover.warts.Any",
  ),
)
trait IntLongPairSupport extends ConfLifecycle with Assertions:
  this: Suite =>

  override def beforeEach(): Unit =
    super.beforeEach()
    EngineConfig.set(originalConf.copy(columnarExecution = true, threadPoolSize = 1))
    ScarletRuntime.get.shuffle.clear()

  protected def absentInt: java.lang.Integer = null

  protected def absentRef(value: Any): Boolean =
    value.asInstanceOf[AnyRef] eq null

  protected def component(row: (Long, Long), ordinal: Int): Any =
    row.productElement(ordinal)

  protected def longComponent(row: (Long, Long), ordinal: Int): Long =
    component(row, ordinal) match
      case value: Long => value
      case _ => fail(s"expected a present long at ordinal $ordinal")

  protected def pairAt(values: Seq[(Long, Long)], index: Int): (Long, Long) =
    values.iterator.drop(index).next()

  protected def pairComponent(values: Seq[(Int, Long)], index: Int, ordinal: Int): Any =
    values.iterator.drop(index).next().asInstanceOf[Product].productElement(ordinal)
