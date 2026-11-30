package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.ColumnarFallback

/**
 * Validates boxed pair rows as `Product2` before an encoder unboxes a component.
 *
 * Classification may have selected a pair kind from the first cell. A later `String` or `Tuple3`
 * used to fail as a `ClassCastException`. This throws [[ColumnarFallback]] so
 * [[ColumnarPlanner.tryRun]] can use the row path. The original iterable is returned, with no
 * copy.
 */
private[execution] object PairRows:

  def products(values: Iterable[Any]): Iterable[Product] =
    requirePairs(values)
    asProducts(values)

  def intPairs(values: Iterable[Any]): Iterable[(Int, Int)] =
    requirePairs(values)
    asIntPairs(values)

  def longPairs(values: Iterable[Any]): Iterable[(Long, Long)] =
    requirePairs(values)
    asLongPairs(values)

  def stringInts(values: Iterable[Any]): Iterable[(String, Int)] =
    requirePairs(values)
    asStringInts(values)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def requirePairs(values: Iterable[Any]): Unit =
    values.iterator.foreach {
      case _: Product2[?, ?] => ()
      case other =>
        val found = other match
          case null => "null"
          case value => value.asInstanceOf[AnyRef].getClass.getName
        throw new ColumnarFallback(s"columnar pair expected a Product2, found $found")
    }

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def asProducts(values: Iterable[Any]): Iterable[Product] =
    values.asInstanceOf[Iterable[Product]]

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def asIntPairs(values: Iterable[Any]): Iterable[(Int, Int)] =
    values.asInstanceOf[Iterable[(Int, Int)]]

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def asLongPairs(values: Iterable[Any]): Iterable[(Long, Long)] =
    values.asInstanceOf[Iterable[(Long, Long)]]

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def asStringInts(values: Iterable[Any]): Iterable[(String, Int)] =
    values.asInstanceOf[Iterable[(String, Int)]]
