package com.ewoodbury.scarlet.support

import com.ewoodbury.scarlet.core.MemoryLimitExceededException
import com.ewoodbury.scarlet.core.internal.MemoryScope

/**
 * An account with a limit, for tests of what a kernel or a reader reserves. Threads may share it.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class CountingMemory(val limit: Long = Long.MaxValue) extends MemoryScope:
  private var now = 0L
  private var high = 0L

  def used: Long = synchronized(now)
  def most: Long = synchronized(high)
  def free: Long = synchronized(limit - now)

  def reserve(bytes: Long): Long = synchronized {
    if bytes > limit - now then throw new MemoryLimitExceededException(limit, now + bytes)
    now += bytes
    high = math.max(high, now)
    now
  }

  def release(bytes: Long): Long = synchronized {
    now -= bytes
    if now < 0L then throw new IllegalStateException(s"$bytes bytes were released twice")
    now
  }
