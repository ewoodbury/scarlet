package com.ewoodbury.scarlet.columnar.internal

/**
 * The least and the greatest of some integer-like keys, and the bits in which any two of them
 * differ. `low` is past `high` when there is no key.
 */
private[columnar] final case class KeySpan(low: Long, high: Long, varying: Long):

  /** How many low bits every key shares. Keys of one hash partition share a few. */
  def sharedBits: Int = if varying == 0L then 0 else java.lang.Long.numberOfTrailingZeros(varying)

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object KeySpan:

  /** Reads every present key of `spans`. `one` is any of the keys. */
  def of(spans: Seq[(Column, Int, Int)], one: Long): KeySpan =
    spans.foldLeft(KeySpan(Long.MaxValue, Long.MinValue, 0L)) {
      case (all, (column, from, until)) =>
        val present =
          if Validity.livePresent(column.validity, until) then Array.emptyLongArray
          else column.validity.words
        val next = column match
          case c: Int32Column => ints(c.values, present, from, until, one)
          case c: Int64Column => longs(c.values, present, from, until, one)
          case c: DateColumn => ints(c.values, present, from, until, one)
          case c: TimestampColumn => longs(c.values, present, from, until, one)
          case c: TimeColumn => longs(c.values, present, from, until, one)
          case other => throw new IllegalStateException(s"key ${other.logicalType}")
        KeySpan(
          math.min(all.low, next.low),
          math.max(all.high, next.high),
          all.varying | next.varying,
        )
    }

  private inline def scan(present: Array[Long], from: Int, until: Int, one: Long)(
      inline key: Int => Long,
  ): KeySpan =
    var low = Long.MaxValue
    var high = Long.MinValue
    var varying = 0L
    var row = from
    while row < until do
      if present.length == 0 || Validity.isSet(present, row) then
        val value = key(row)
        if value < low then low = value
        if value > high then high = value
        varying |= value ^ one
      row += 1
    KeySpan(low, high, varying)

  private def ints(
      values: Array[Int],
      present: Array[Long],
      from: Int,
      until: Int,
      one: Long,
  ): KeySpan = scan(present, from, until, one)(row => values(row).toLong)

  private def longs(
      values: Array[Long],
      present: Array[Long],
      from: Int,
      until: Int,
      one: Long,
  ): KeySpan = scan(present, from, until, one)(row => values(row))
