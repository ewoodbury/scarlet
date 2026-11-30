package com.ewoodbury.scarlet.columnar

import java.util.concurrent.ConcurrentHashMap

import com.ewoodbury.scarlet.core.JobScope

/**
 * Tracks open [[SpillStore]] instances by the [[JobScope]] id in effect at construction. A job
 * can then close leftover stores (and their published files) even when [[SpillStore.withSpill]]
 * was not used.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
object SpillJobs:

  private val open = new ConcurrentHashMap[SpillStore, java.lang.Long]()

  private[columnar] def register(store: SpillStore): Unit =
    JobScope.current.foreach { job =>
      val _ = open.put(store, java.lang.Long.valueOf(job))
    }

  private[columnar] def unregister(store: SpillStore): Unit =
    val _ = open.remove(store)

  def releaseJob(jobId: Long): Unit =
    val stale = new java.util.ArrayList[SpillStore]()
    open.forEach { (store, job) =>
      if job.longValue == jobId then stale.add(store)
    }
    stale.forEach { store =>
      unregister(store)
      store.close()
    }
