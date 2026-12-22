package com.ewoodbury.scarlet.core.note

import java.util.IdentityHashMap
import java.util.concurrent.atomic.AtomicLong

/**
 * Dictionary pages noted by string identity. A Parquet chunk that stayed fully dictionary-encoded
 * registers each dictionary entry's `String` instance. `DictCode` then interns each entry once, in
 * first-seen row order, instead of once per row. A plain or mixed chunk does not note, so those
 * rows keep the per-row intern. The note lives here because the Parquet reader does not depend on
 * the columnar engine, and the scan clones the value array before `DictCode` runs.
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

  /** One noted dictionary. `indexOf` maps each entry instance to its dictionary slot. */
  private[scarlet] final class Page(
      val dictionary: Array[String],
      val indexOf: IdentityHashMap[String, Integer],
  )

  private val byString = new IdentityHashMap[String, Page]()
  private val entryInternCount = new AtomicLong
  private val rowInternCount = new AtomicLong
  private var pass = true

  /**
   * When false, [[note]] records nothing and encode stays on the per-row path. Tests use this to
   * time that path against the noted one. Production reads leave it true.
   */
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

  /** Registers `dictionary` until an encode adopts the pages those instances belong to. */
  def note(dictionary: Array[String]): Unit =
    if pass && dictionary.length > 0 then this.synchronized(register(dictionary))

  /**
   * The noted page of every present string, or `null` when any present string is unnoted or the
   * batch has no present row. Adopted pages are dropped, so a later encode of the same instances
   * uses the per-row path.
   */
  def take(
      values: Array[String],
      present: Array[Boolean],
      length: Int,
  ): IdentityHashMap[String, Page] =
    this.synchronized(snapshot(values, present, length))

  private def register(dictionary: Array[String]): Unit =
    val indexOf = new IdentityHashMap[String, Integer](math.max(dictionary.length * 2, 4))
    val page = new Page(dictionary, indexOf)
    var at = 0
    while at < dictionary.length do
      val text = dictionary(at)
      if text != null then
        val _ = indexOf.put(text, Integer.valueOf(at))
        val _ = byString.put(text, page)
      at += 1

  private def snapshot(
      values: Array[String],
      present: Array[Boolean],
      length: Int,
  ): IdentityHashMap[String, Page] =
    val seen = new IdentityHashMap[String, Page](math.max(length * 2, 4))
    val pages = new IdentityHashMap[Page, java.lang.Boolean]()
    var row = 0
    var ok = true
    while row < length && ok do
      if present(row) then
        val page = byString.get(values(row))
        if page eq null then ok = false
        else
          val _ = seen.put(values(row), page)
          val _ = pages.put(page, java.lang.Boolean.TRUE)
      row += 1
    if !ok || seen.isEmpty then null
    else
      release(pages)
      seen

  private def release(pages: IdentityHashMap[Page, java.lang.Boolean]): Unit =
    val iterator = pages.keySet().iterator()
    while iterator.hasNext do
      val page = iterator.next()
      val dictionary = page.dictionary
      var at = 0
      while at < dictionary.length do
        val text = dictionary(at)
        if text != null && (byString.get(text) eq page) then
          val _ = byString.remove(text)
        at += 1
