package com.ewoodbury.scarlet.execution

import org.scalatest.Assertions
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans

/**
 * Shared sources, the identity flatMap and reference printers for the row/column boundary suites.
 */
trait MixedPairSupport extends Assertions with Matchers with RowPathSupport with NullIntPair:

  /** A present pair first, so the scan lowers, then a null key. */
  protected def nullKey: Dataset[(Int, Int)] =
    DatasetPlans.fromIterable(Seq((1, 10), erased(None, Some(20)), (2, 30)), 1)

  /** A present pair first, so the scan lowers, then a null value on key 2. */
  protected def nullValue: Dataset[(Int, Int)] =
    DatasetPlans.fromIterable(Seq((1, 10), erased(Some(2), None), (3, 30)), 1)

  /** (1,10), (2,20), (1,30), (3,40): keys 1, 2 and 3 with counts 2, 1 and 1. */
  protected def mixedPairs: Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(Array(1, 2, 1, 3), Array(10, 20, 30, 40), 2)

  /** (1,10), (2,20), (3,30), (4,40) over two partitions. */
  protected def scanPairs: Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(Array(1, 2, 3, 4), Array(10, 20, 30, 40), 2)

  /** (1,10), (2,20) over one partition. */
  protected def pairScan: Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 1)

  /** (2,30), (3,40) over one partition; the cogroup tests pair it after [[pairScan]]. */
  protected def latePairs: Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(Array(2, 3), Array(30, 40), 1)

  /** 1, 2, 3 and 4 over two partitions. */
  protected def scanInts: Dataset[Int] =
    DatasetPlans.ofInts(Array(1, 2, 3, 4), 2)

  /** 3, 1, 4 and 2 over two partitions. */
  protected def unsortedInts: Dataset[Int] =
    DatasetPlans.ofInts(Array(3, 1, 4, 2), 2)

  /** The identity flatMap: one row in, one row out. */
  protected def keep(row: (Int, Int)): Seq[(Int, Int)] = Seq(row)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Product",
    ),
  )
  protected def show(rows: Iterable[Any]): Seq[String] = rows.toSeq.map(showCell)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Product",
    ),
  )
  protected def showCell(cell: Any): String = cell match
    case null => "null"
    case None => "None"
    case Some(value) => "Some(" + showCell(value) + ")"
    case product: Product =>
      val cells = (0 until product.productArity).map { index =>
        showCell(product.productElement(index))
      }
      cells.mkString("[", ",", "]")
    case other => String.valueOf(other)
