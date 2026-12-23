package com.ewoodbury.scarlet.columnar.internal

/**
 * Min-heap of run ids. Order is `keys(id)`, then the smaller id.
 *
 * The caller owns `keys` and writes `keys(id)` before each `push`. That id keeps the key until
 * `pop`. A present key and an effective key (a null sorts as zero, or `""` for a string) are both
 * just a value in the array, so the merge loop grows no branch and boxes nothing.
 *
 * The sift loops are written once here as `inline` bodies over the node array; `lessAt` compares
 * the ids at two heap positions. Each kind is a final class whose own private `siftUp` /
 * `siftDown` / `less` expand them with its compare, so every kind keeps its own primitive loop and
 * no call site sees more than one receiver.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object RunHeap:

  /** `order` is the key compare of two ids. Ties go to the smaller id. */
  inline def ordered(order: Int, leftId: Int, rightId: Int): Boolean =
    order < 0 || (order == 0 && leftId < rightId)

  inline def siftUp(nodes: Array[Int], start: Int, inline lessAt: (Int, Int) => Boolean): Unit =
    var at = start
    var moved = true
    while (moved && at > 0) {
      val parent = (at - 1) >>> 1
      if (lessAt(at, parent)) then
        swap(nodes, at, parent)
        at = parent
      else moved = false
    }

  inline def siftDown(
      nodes: Array[Int],
      size: Int,
      start: Int,
      inline lessAt: (Int, Int) => Boolean,
  ): Unit =
    var at = start
    var moved = true
    while (moved) {
      val left = at * 2 + 1
      val right = left + 1
      var best = at
      if (left < size && lessAt(left, best)) then best = left
      if (right < size && lessAt(right, best)) then best = right
      if (best == at) then moved = false
      else
        swap(nodes, at, best)
        at = best
    }

  def swap(nodes: Array[Int], left: Int, right: Int): Unit =
    val held = nodes(left)
    nodes(left) = nodes(right)
    nodes(right) = held

/** [[RunHeap]] over int keys. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] final class OrderedRunHeap(keys: Array[Int]):

  private val nodes = new Array[Int](keys.length)
  private var size: Int = 0

  def isEmpty: Boolean = size == 0

  def pop(): Int =
    val chosen = nodes(0)
    size -= 1
    if (size > 0) then
      nodes(0) = nodes(size)
      siftDown(0)
    chosen

  /** `keys(id)` is already the sort key. Leave it unchanged until [[pop]] returns this id. */
  def push(id: Int): Unit =
    nodes(size) = id
    siftUp(size)
    size += 1

  private def less(leftId: Int, rightId: Int): Boolean =
    RunHeap.ordered(Integer.compare(keys(leftId), keys(rightId)), leftId, rightId)
  private def siftUp(start: Int): Unit =
    RunHeap.siftUp(nodes, start, (a, b) => less(nodes(a), nodes(b)))
  private def siftDown(start: Int): Unit =
    RunHeap.siftDown(nodes, size, start, (a, b) => less(nodes(a), nodes(b)))

/** [[RunHeap]] over long keys. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] final class OrderedRunHeapLong(keys: Array[Long]):

  private val nodes = new Array[Int](keys.length)
  private var size: Int = 0

  def isEmpty: Boolean = size == 0

  def pop(): Int =
    val chosen = nodes(0)
    size -= 1
    if (size > 0) then
      nodes(0) = nodes(size)
      siftDown(0)
    chosen

  /** `keys(id)` is already the sort key. Leave it unchanged until [[pop]] returns this id. */
  def push(id: Int): Unit =
    nodes(size) = id
    siftUp(size)
    size += 1

  private def less(leftId: Int, rightId: Int): Boolean =
    RunHeap.ordered(java.lang.Long.compare(keys(leftId), keys(rightId)), leftId, rightId)
  private def siftUp(start: Int): Unit =
    RunHeap.siftUp(nodes, start, (a, b) => less(nodes(a), nodes(b)))
  private def siftDown(start: Int): Unit =
    RunHeap.siftDown(nodes, size, start, (a, b) => less(nodes(a), nodes(b)))

/** [[RunHeap]] over string keys. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] final class OrderedRunHeapString(keys: Array[String]):

  private val nodes = new Array[Int](keys.length)
  private var size: Int = 0

  def isEmpty: Boolean = size == 0

  def pop(): Int =
    val chosen = nodes(0)
    size -= 1
    if (size > 0) then
      nodes(0) = nodes(size)
      siftDown(0)
    chosen

  /** `keys(id)` is already the sort key. Leave it unchanged until [[pop]] returns this id. */
  def push(id: Int): Unit =
    nodes(size) = id
    siftUp(size)
    size += 1

  private def less(leftId: Int, rightId: Int): Boolean =
    RunHeap.ordered(keys(leftId).compareTo(keys(rightId)), leftId, rightId)
  private def siftUp(start: Int): Unit =
    RunHeap.siftUp(nodes, start, (a, b) => less(nodes(a), nodes(b)))
  private def siftDown(start: Int): Unit =
    RunHeap.siftDown(nodes, size, start, (a, b) => less(nodes(a), nodes(b)))
