package com.ewoodbury.scarlet.core.internal

/**
 * The account of the running query, for code that cannot see the query itself: scan readers and
 * kernels. [[WorkerLocals]] carries it to pool threads.
 */
private[scarlet] trait MemoryScope:

  /** Adds `bytes` to the account, or throws when a limit refuses them. Gives the new total. */
  def reserve(bytes: Long): Long

  def release(bytes: Long): Long

  /** The most the query may hold, or `Long.MaxValue` when nothing limits it. */
  def limit: Long

  /** What the query may still reserve before a limit refuses it. */
  def free: Long

private[scarlet] object MemoryScope:
  private val scoped = new ThreadLocal[Option[MemoryScope]]:
    override def initialValue(): Option[MemoryScope] = None

  /** The account bound on this thread. None outside of a query, where nothing is counted. */
  def current: Option[MemoryScope] = scoped.get()

  def using[A](scope: Option[MemoryScope])(body: => A): A =
    val previous = scoped.get()
    scoped.set(scope)
    try body
    finally scoped.set(previous)

/**
 * What one owner has reserved, which it moves up and down as its arrays grow and go. The workers
 * of one operator may share it. [[close]] gives everything back.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class Reservation(scope: Option[MemoryScope]):
  private var held = 0L

  def bytes: Long = synchronized(held)

  def set(bytes: Long): Unit = synchronized {
    scope.foreach { memory =>
      if bytes > held then { val _ = memory.reserve(bytes - held) }
      else if bytes < held then { val _ = memory.release(held - bytes) }
      // Not reached when the limit refuses the growth, so what was held stays right.
      held = bytes
    }
  }

  def add(bytes: Long): Unit = synchronized(set(held + bytes))

  def close(): Unit = set(0L)
