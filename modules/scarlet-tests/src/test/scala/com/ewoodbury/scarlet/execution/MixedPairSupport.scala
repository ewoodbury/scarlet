package com.ewoodbury.scarlet.execution

import org.scalatest.Assertions
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.ScarletConf
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** Shared null-pair sources and reference printers for mixed join and take suites. */
trait MixedPairSupport extends Assertions with Matchers:

  /** A present pair first, so the scan lowers, then a null key. */
  protected def nullKey: DistCollection[(Int, Int)] =
    DistCollection(Seq((1, 10), erased(None, Some(20)), (2, 30)), 1)

  /** A present pair first, so the scan lowers, then a null value on key 2. */
  protected def nullValue: DistCollection[(Int, Int)] =
    DistCollection(Seq((1, 10), erased(Some(2), None), (3, 30)), 1)

  protected def row[A](body: => A): A =
    val current = ScarletConf.get
    try
      ScarletConf.set(current.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      ScarletConf.set(current)
      ScarletRuntime.get.shuffle.clear()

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

  /** Named erasure boundary. `Tuple2` keeps a null `Integer`; `(Int, Int)` would unbox it. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  protected def erased(key: Option[Int], value: Option[Int]): (Int, Int) =
    val left: AnyRef = key match
      case Some(present) => Int.box(present)
      case None => null
    val right: AnyRef = value match
      case Some(present) => Int.box(present)
      case None => null
    Tuple2(left, right).asInstanceOf[(Int, Int)]
