package com.ewoodbury.scarlet.core.internal

/**
 * Drops values that cannot be in a top-n while a column is decoded.
 *
 * The heap belongs to the calling thread. A value worse than `limit` values already kept on that
 * thread cannot be in the global top `limit`, so the threads do not share the heap. Equal leads
 * stay: a later key can reorder them. Nulls sort last in both directions, so a dropped value is
 * recorded as absent only when nulls are last. [[WorkerLocals]] carries the spec onto a decode
 * worker; each worker builds its own heap.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.While",
  ),
)
private[scarlet] object TextLeadGate:

  /** Above this many kept rows the heap is not used. */
  val Most: Int = 1 << 20

  /** The first sort column, how many rows stay, and whether a larger lead comes first. */
  final class Spec(val column: String, val limit: Int, val descending: Boolean)

  private val scoped = new ThreadLocal[Spec]
  private val heaps = new ThreadLocal[Heap]

  /** The spec bound on this thread, or null when the gate is off. */
  def current: Spec = scoped.get()

  /** A signed value as a word whose unsigned order is the signed order. */
  def ordered(value: Long): Long = value ^ java.lang.Long.MIN_VALUE

  /**
   * Binds `spec` on this thread for `body` and restores the previous binding. A nested bind of the
   * same spec keeps the heap. `spec` null clears the gate for `body`.
   */
  def using[A](spec: Spec)(body: => A): A =
    val previous = scoped.get()
    if previous eq spec then body
    else
      val saved = heaps.get()
      scoped.set(spec)
      heaps.remove()
      try body
      finally
        scoped.set(previous)
        heaps.set(saved)

  /** Whether the heap already holds `limit` leads. Absent rows then sort after the top. */
  def full: Boolean =
    val spec = scoped.get()
    if spec eq null then false
    else
      val found = heaps.get()
      (found ne null) && found.full

  /**
   * Whether `ascending` cannot be in the top. Smaller unsigned comes first unless the spec is
   * descending. A tie is kept. A column other than the spec's is kept.
   */
  def rejects(column: String, ascending: Long): Boolean =
    val spec = scoped.get()
    if (spec eq null) || spec.column != column then false
    else heap(spec).rejects(word(spec, ascending))

  /** Records `ascending` on this thread's heap. A fixed-width column does this, then [[worse]]. */
  def observe(column: String, ascending: Long): Unit =
    val seen = rejects(column, ascending)
    if seen then ()

  /**
   * Whether `ascending` is strictly worse than `limit` values already recorded. Does not change
   * the heap, so a row accepted before the bar moved can be dropped once every value is recorded.
   */
  def worse(column: String, ascending: Long): Boolean =
    val spec = scoped.get()
    if (spec eq null) || spec.column != column then false
    else
      val found = heaps.get()
      (found ne null) && found.worseThan(word(spec, ascending))

  private def word(spec: Spec, ascending: Long): Long =
    if spec.descending then ~ascending else ascending

  private def heap(spec: Spec): Heap =
    val found = heaps.get()
    if found ne null then found
    else
      val made = new Heap(spec.limit)
      heaps.set(made)
      made

  /** The worst of the best `limit` words sits at the root. Smaller unsigned is better. */
  private final class Heap(limit: Int):
    private val words = new Array[Long](math.max(limit, 1))
    private var size = 0

    def full: Boolean = size == limit

    def worseThan(word: Long): Boolean =
      size == limit && java.lang.Long.compareUnsigned(word, words(0)) > 0

    def rejects(word: Long): Boolean =
      if size < limit then
        words(size) = word
        siftUp(size)
        size += 1
        false
      else
        val compared = java.lang.Long.compareUnsigned(word, words(0))
        if compared > 0 then true
        else if compared < 0 then
          words(0) = word
          siftDown(0)
          false
        else false

    private def siftUp(start: Int): Unit =
      var child = start
      val word = words(child)
      var stop = false
      while child > 0 && !stop do
        val parent = (child - 1) >>> 1
        if java.lang.Long.compareUnsigned(word, words(parent)) > 0 then
          words(child) = words(parent)
          child = parent
        else stop = true
      words(child) = word

    private def siftDown(start: Int): Unit =
      var parent = start
      val word = words(parent)
      var stop = false
      while !stop do
        val left = parent * 2 + 1
        if left >= size then stop = true
        else
          val right = left + 1
          val child =
            if right < size &&
              java.lang.Long.compareUnsigned(words(right), words(left)) > 0
            then right
            else left
          if java.lang.Long.compareUnsigned(words(child), word) > 0 then
            words(parent) = words(child)
            parent = child
          else stop = true
      words(parent) = word
