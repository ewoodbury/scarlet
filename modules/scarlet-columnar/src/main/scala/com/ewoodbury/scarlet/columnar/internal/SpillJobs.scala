package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.ConcurrentHashMap

import scala.jdk.CollectionConverters.*

import com.ewoodbury.scarlet.core.internal.JobScope

/**
 * Tracks open [[SpillStore]] instances by the [[com.ewoodbury.scarlet.core.internal.JobScope]] id
 * in effect at construction. A job can then close leftover stores (and their published files) even
 * when [[SpillStore.withSpill]] was not used.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
private[scarlet] object SpillJobs:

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
      if job.longValue == jobId then { val _ = stale.add(store) }
    }
    stale.forEach(unregister)
    closeEach(stale.asScala)

  /**
   * Closes every store independently. The first error is rethrown; later errors are suppressed on
   * it so one failed close cannot leak the rest.
   */
  private[columnar] def closeEach(stores: Iterable[AutoCloseable]): Unit =
    val failure = stores.foldLeft(Option.empty[Exception]) { (seen, store) =>
      try
        store.close()
        seen
      catch
        case thrown: Exception =>
          seen match
            case Some(first) =>
              first.addSuppressed(thrown)
              seen
            case None => Some(thrown)
    }
    failure match
      case Some(thrown) => throw thrown
      case None => ()
