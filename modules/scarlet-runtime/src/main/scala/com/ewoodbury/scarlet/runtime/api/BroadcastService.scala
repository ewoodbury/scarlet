package com.ewoodbury.scarlet.runtime.api

import com.ewoodbury.scarlet.core.BroadcastId

/**
 * Service for broadcasting small datasets to all nodes in a cluster. For the local implementation,
 * this simply stores data in memory.
 */
trait BroadcastService:
  /**
   * Broadcast a small dataset and return a broadcast ID for later reference.
   */
  def broadcast[T](data: Seq[T]): BroadcastId

  /**
   * Retrieve broadcast data by ID.
   */
  def getBroadcast[T](id: BroadcastId): Seq[T]

  /**
   * Clean up broadcast data (primarily for testing).
   */
  def clear(): Unit

  /**
   * Drops broadcasts written while [[com.ewoodbury.scarlet.core.JobScope]] was bound to `jobId`.
   * The default is a no-op. Third-party services must override this to drop their job-scoped data;
   * otherwise the "nothing stored after N jobs" guarantee does not hold for that implementation.
   * [[com.ewoodbury.scarlet.runtime.local.LocalBroadcastService]] overrides it.
   */
  def releaseJob(jobId: Long): Unit = ()
