package com.ewoodbury.scarlet.execution

/**
 * A null int or long stays null. Boxing, then the tuple cast, keeps the null. A plain `(Int, Int)`
 * would unbox it to zero.
 */
trait NullIntPair:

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

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  protected def erasedLong(key: Option[Long], value: Option[Long]): (Long, Long) =
    val left: AnyRef = key match
      case Some(present) => Long.box(present)
      case None => null
    val right: AnyRef = value match
      case Some(present) => Long.box(present)
      case None => null
    Tuple2(left, right).asInstanceOf[(Long, Long)]
