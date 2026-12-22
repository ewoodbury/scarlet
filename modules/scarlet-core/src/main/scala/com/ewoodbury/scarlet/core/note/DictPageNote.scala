package com.ewoodbury.scarlet.core.note

import java.util.concurrent.atomic.AtomicLong
import java.util.{ArrayDeque, IdentityHashMap}

/**
 * Dictionary pages noted by string identity. A Parquet chunk that stayed fully dictionary-encoded
 * registers each dictionary entry's `String` instance. `DictCode` then resolves repeated instances
 * with one identity probe, and interns each distinct string once, in first-seen row order. A plain
 * or mixed chunk does not note, so those rows keep the per-row intern. The note lives here because
 * the Parquet reader does not depend on the columnar engine, and the scan copies the value array
 * before `DictCode` runs.
 *
 * Unadopted pages are capped. A scan that never reaches `DictCode` cannot grow the registry
 * without bound, and adopting a page drops its instances so a later encode of the same chunk uses
 * the per-row path.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.MutableDataStructures",
  ),
)
private[scarlet] object DictPageNote:

  /** One noted dictionary. The array is the one the reader decoded, not a copy of its text. */
  private final class Page(val dictionary: Array[String])

  /** Pages still waiting for an encode. Oldest is evicted first. */
  private val pages = new ArrayDeque[Page]()

  /** Entry instance to the page that currently owns it. */
  private val byString = new IdentityHashMap[String, Page]()

  /** Enough for one wide row group; older unadopted pages are dropped past this. */
  private val maxPages = 128

  /** Caps retained dictionary instances across queries that never encode. */
  private val maxEntries = 200000

  private val entryInternCount = new AtomicLong
  private val rowInternCount = new AtomicLong

  /**
   * Production leaves this false. While it is false, [[note]] records nothing and encode stays on
   * the per-row path. The noted path measured slower than that intern, so only tests turn it on.
   * The flag is read once per column, not per row.
   */
  private var pass = false

  /** When false, [[note]] records nothing and encode stays on the per-row path. */
  private[scarlet] def passThrough: Boolean = pass

  private[scarlet] def passThrough_=(value: Boolean): Unit =
    pass = value

  /** Clears the fast-path and per-row intern counters. */
  def resetProof(): Unit =
    entryInternCount.set(0L)
    rowInternCount.set(0L)

  /** Dictionary entries interned by the fast path since the last [[resetProof]]. */
  def entryInterns: Long = entryInternCount.get()

  /** Present rows interned by the per-row path since the last [[resetProof]]. */
  def rowInterns: Long = rowInternCount.get()

  private[scarlet] def addEntryInterns(count: Int): Unit =
    if count != 0 then
      val _ = entryInternCount.addAndGet(count.toLong)

  private[scarlet] def addRowInterns(count: Int): Unit =
    if count != 0 then
      val _ = rowInternCount.addAndGet(count.toLong)

  /** Registers `dictionary` until an encode adopts it or the cap evicts it. */
  def note(dictionary: Array[String]): Unit =
    if pass && dictionary.length > 0 then this.synchronized(register(dictionary))

  /**
   * Adopts the noted page of the first present string and returns that dictionary's length.
   * Returns `-1` when nothing present was noted, so the caller keeps the per-row intern. The check
   * is one identity lookup; it does not walk the batch.
   */
  def adopt(values: Array[String], present: Array[Boolean], length: Int): Int =
    if !pass then -1
    else
      var row = 0
      var text: String = null
      while row < length && (text eq null) do
        if present(row) then text = values(row)
        row += 1
      if text eq null then -1
      else this.synchronized(adoptText(text))

  private def register(dictionary: Array[String]): Unit =
    val page = new Page(dictionary)
    var at = 0
    var stored = 0
    while at < dictionary.length do
      val text = dictionary(at)
      if text != null then
        val _ = byString.put(text, page)
        stored += 1
      at += 1
    if stored > 0 then
      pages.addLast(page)
      evict()
      // A single dictionary larger than the cap is not retained: encode falls back per row.
      if (pages.peekLast() eq page) && byString.size > maxEntries then release(page)

  private def adoptText(text: String): Int =
    val page = byString.get(text)
    if page eq null then -1
    else
      val length = page.dictionary.length
      release(page)
      length

  /** Drops the oldest pages until both caps hold. Caller holds the lock. */
  private def evict(): Unit =
    var dropping = true
    while dropping do
      val overPages = pages.size > maxPages
      val overEntries = byString.size > maxEntries && pages.size > 1
      if overPages || overEntries then
        val oldest = pages.peekFirst()
        if oldest eq null then dropping = false
        else release(oldest)
      else dropping = false

  /** Removes `page` and any instances that still point at it. Caller holds the lock. */
  private def release(page: Page): Unit =
    val _ = pages.remove(page)
    val dictionary = page.dictionary
    var at = 0
    while at < dictionary.length do
      val text = dictionary(at)
      if text != null && (byString.get(text) eq page) then
        val _ = byString.remove(text)
      at += 1
