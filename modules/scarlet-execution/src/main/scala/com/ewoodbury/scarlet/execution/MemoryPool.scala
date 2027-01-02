package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.MemoryLimitExceededException
import com.ewoodbury.scarlet.core.internal.Check.require
import com.ewoodbury.scarlet.core.internal.MemoryLimit

/**
 * The bytes that all queries of a process may hold together. Each running query takes what its
 * [[MemoryAccount]] reserves, in steps of [[MemoryPool.Step]], and gives it back when it ends.
 *
 * A query that starts while the pool is full waits up to `patience` for another one to end. A
 * running query never waits, because two that hold memory and wait for each other would both stop:
 * it fails with an error that names the pool.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class MemoryPool(val capacity: Long, patience: Long):
  require(capacity > 0L, s"the memory pool needs a positive capacity, got $capacity")

  private var used = 0L
  private var queries = 0

  def usedBytes: Long = synchronized(used)

  /** Queries that have started and not ended. */
  def running: Int = synchronized(queries)

  /**
   * What each query holds from its start. Readers and kernels use some memory before they reserve
   * any, and a little that nobody counts, so many queries that hold nothing yet can fill the heap.
   * One that finds less room than this takes what there is.
   */
  private val least = math.min(MemoryPool.Least, capacity / MemoryPool.Starters)

  /**
   * Waits for room to start one more query, and calls `check` now and then, which throws when the
   * query was cancelled meanwhile. A query always starts when no other one runs. Gives the bytes
   * that the query holds from now on.
   */
  def enter(check: () => Unit): Long = synchronized {
    val until = System.nanoTime() + patience * 1000000L
    while queries > 0 && noRoom && System.nanoTime() < until do
      wait(math.min(MemoryPool.CheckMillis, math.max(patience, 1L)))
      check()
    if queries > 0 && noRoom then
      throw MemoryPool.refused(
        capacity,
        used,
        s"Scarlet's memory pool is full: $queries running queries hold $used of $capacity bytes, " +
          s"and the next query needs its $leastRoom bytes, and none made room within " +
          s"$patience ms",
      )
    queries += 1
    val taken = math.max(math.min(least, capacity - used), 0L)
    used += taken
    taken
  }

  /** Counts a query that runs inside another one. It must not wait, for that one waits for it. */
  def join(): Unit = synchronized { queries += 1 }

  /**
   * The pool grants in steps of at most [[MemoryPool.Step]] beyond what a query uses, so another
   * query can leave one step less than [[least]] free while it still has no room of its own to
   * spare. Treat that step, up to half of the least share, as the least share fitting.
   */
  private def leastRoom: Long = math.max(least - MemoryPool.Step, least / 2L)

  private def noRoom: Boolean = capacity - used < leastRoom

  /** A query that [[enter]]ed has ended and holds `bytes`. */
  def leave(bytes: Long): Unit = synchronized {
    queries -= 1
    used -= bytes
    notifyAll()
  }

  /**
   * Takes `bytes` more for a query that holds `held`, and up to `extra` on top when there is room.
   * Gives what it took.
   */
  def take(bytes: Long, extra: Long, held: Long): Long = synchronized {
    val room = capacity - used
    if bytes > room then
      throw MemoryPool.refused(
        capacity,
        used + bytes,
        s"Scarlet's memory pool is full: this query holds $held bytes and needs $bytes more, " +
          s"other queries hold ${used - held}, and the pool has $capacity",
      )
    val taken = bytes + math.min(extra, room - bytes)
    used += taken
    taken
  }

  def give(bytes: Long): Unit = synchronized {
    used -= bytes
    notifyAll()
  }

private[scarlet] object MemoryPool:

  /** The one public setting: a share of the heap such as `50%`, or a size such as `512m`. */
  val Property: String = MemoryLimit.Property

  /** What a query takes at once, so that few reservations reach the pool. */
  val Step: Long = 1L << 20

  /** The most that a query holds from its start. */
  private val Least = 16L << 20

  /**
   * A small pool lets this many queries start at once, if they hold no more than at their start.
   */
  private val Starters = 32L

  /** How often a waiting query looks whether it was cancelled. */
  private val CheckMillis = 50L

  /** How long a new query waits for room, in milliseconds. */
  private val Patience = 10000L

  /** The pool every query of this process shares. Reads [[Property]] once, at the first query. */
  lazy val shared: MemoryPool =
    new MemoryPool(MemoryLimit.configured, Patience)

  def limitOf(text: String, heap: Long): Long = MemoryLimit.limitOf(text, heap)

  private def refused(capacity: Long, wanted: Long, why: String): MemoryLimitExceededException =
    MemoryLimitExceededException.of(
      capacity,
      wanted,
      s"$why. Run fewer queries at once, or raise the pool with -D$Property (a share of the " +
        "heap such as 60%, or a size such as 4g)",
    )
