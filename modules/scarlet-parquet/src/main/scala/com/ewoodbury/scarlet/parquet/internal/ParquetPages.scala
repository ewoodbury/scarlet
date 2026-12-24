package com.ewoodbury.scarlet.parquet.internal

/** How many data pages a scan decoded. Footer reads and dictionary inspection do not count. */
private[parquet] object ParquetPages:
  private val decoded = new java.util.concurrent.atomic.AtomicInteger

  def reset(): Unit =
    val _ = decoded.set(0)

  def note(): Unit =
    val _ = decoded.incrementAndGet()

  def count: Int = decoded.get()
