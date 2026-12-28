package com.ewoodbury.scarlet.core

/**
 * The one `memoryLimitBytes` working-set check, shared by call sites that cannot see a query's
 * [[MemoryAccount]]: task threads and sort threads carry only the query options. A working set
 * whose estimate passes the current limit is refused with [[MemoryLimitExceededException]], naming
 * the limit and the observed bytes; no limit keeps the caller's behavior. [[withReservation]] adds
 * the per-thread held-bytes bookkeeping the columnar sorts use, releasing in `finally` on success
 * and on failure.
 */
private[scarlet] object MemoryLimitCheck:

  /** Throws when `observed` bytes exceed the current `memoryLimitBytes`, when one is bound. */
  def check(observed: Long): Unit =
    QueryOptions.current.memoryLimitBytes.foreach { limit =>
      if observed > limit then throw new MemoryLimitExceededException(limit, observed)
    }

  /**
   * Holds `bytes` against `held` for `body`, refusing first when the new total exceeds the current
   * limit. Nested reservations on the same thread accumulate; each is released in `finally`, on
   * success and on failure.
   */
  def withReservation[A](held: ThreadLocal[Long], bytes: Long)(body: => A): A =
    val next = held.get() + bytes
    check(next)
    held.set(next)
    try body
    finally held.set(held.get() - bytes)
