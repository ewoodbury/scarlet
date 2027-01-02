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

  /** The spec bound on this thread, or none when the gate is off. */
  def active: Option[Spec] =
    val found = scoped.get()
    if found eq null then None else Some(found)

  /**
   * This thread's heap for `spec`. A row loop holds the result and does not look the thread up, or
   * compare the column name, again.
   */
  def bind(spec: Spec): Bound = Bound.open(spec.descending, heap(spec))

  /** A signed value as a word whose unsigned order is the signed order. */
  def ordered(value: Long): Long = value ^ java.lang.Long.MIN_VALUE

  /** Heap calls for one column. Built once per batch, then used for every row. */
  final class Bound private (descending: Boolean, heap: Heap):
    def full: Boolean = heap.full

    /** Records `ascending`. A tie is kept and the heap does not change. */
    def observe(ascending: Long): Unit =
      val rejected = heap.rejects(word(ascending))
      if rejected then ()

    /**
     * Whether `ascending` cannot be in the top. A tie is kept. A better lead replaces the worst.
     * The caller records a rejected value as absent.
     */
    def rejects(ascending: Long): Boolean = heap.rejects(word(ascending))

    /** Whether `ascending` is strictly worse than `limit` values already recorded. */
    def worse(ascending: Long): Boolean = heap.worseThan(word(ascending))

    private def word(ascending: Long): Long =
      if descending then ~ascending else ascending

  object Bound:
    private[TextLeadGate] def open(descending: Boolean, heap: Heap): Bound =
      new Bound(descending, heap)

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

  /**
   * Runs `body` with the gate off, then restores it. A scan that still has to filter must not drop
   * a lead the filter can reject.
   */
  def suspended[A](body: => A): A = using(null)(body)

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
