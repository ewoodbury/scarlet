package com.ewoodbury.scarlet.columnar

import scala.annotation.static

/**
 * The equal-key group walk [[SortMerge]], [[LongSortMerge]] and [[StringSortMerge]] share over two
 * sides sorted by key. `order(l, r)` compares the keys at sorted positions `l` and `r`, and
 * `leftEnd(at)` / `rightEnd(at)` end the equal-key group that starts at `at`. Each shared group
 * goes to `both(leftStart, leftEnd, rightStart, rightEnd)`.
 *
 * With `tails`, a left-only group goes to `leftOnly(start, end)`, including the groups left after
 * the right side runs out, and a right-only group goes to `rightOnly(start, end)` when
 * `preserveRight`. Without `tails` an unmatched group is skipped and the walk stops when either
 * side runs out (the inner join).
 *
 * The walk expands in the caller's own method, so a counter or cursor the callbacks update is the
 * caller's local, and each kind compiles its own loop. The body names only its parameters, so it
 * needs no `inline$` accessor.
 */
private[columnar] final class SortMergeWalk private ()

/**
 * `addMatches` and `withNulls` are JVM statics: a call site is one `invokestatic`, which keeps
 * each kind's `countOuter` under 325 bytes.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object SortMergeWalk:

  inline def groups(
      leftLength: Int,
      rightLength: Int,
      inline tails: Boolean,
      preserveRight: Boolean,
  )(inline order: (Int, Int) => Int, inline leftEnd: Int => Int, inline rightEnd: Int => Int)(
      inline leftOnly: (Int, Int) => Unit,
      inline rightOnly: (Int, Int) => Unit,
      inline both: (Int, Int, Int, Int) => Unit,
  ): Unit =
    var leftAt = 0
    var rightAt = 0
    // Each cursor is read into a `val` once, so the inlined callbacks take stable arguments and
    // the inliner does not rebind them (that grew countOuter past 325 bytes).
    while (leftAt < leftLength && rightAt < rightLength) {
      val l = leftAt
      val r = rightAt
      val cmp = order(l, r)
      if (cmp < 0) then
        val end = leftEnd(l)
        inline if (tails) then leftOnly(l, end)
        leftAt = end
      else if (cmp > 0) then
        val end = rightEnd(r)
        inline if (tails) then if (preserveRight) then rightOnly(r, end)
        rightAt = end
      else
        val leftStop = leftEnd(l)
        val rightStop = rightEnd(r)
        both(l, leftStop, r, rightStop)
        leftAt = leftStop
        rightAt = rightStop
    }
    inline if (tails) then
      while (leftAt < leftLength) {
        val l = leftAt
        val end = leftEnd(l)
        leftOnly(l, end)
        leftAt = end
      }
      if (preserveRight) then
        while (rightAt < rightLength) {
          val r = rightAt
          val end = rightEnd(r)
          rightOnly(r, end)
          rightAt = end
        }

  /** `total + leftRows * rightRows`. Past `Int.MaxValue` the output cannot be one batch. */
  @static def addMatches(total: Int, leftRows: Int, rightRows: Int): Int =
    val next = total.toLong + leftRows.toLong * rightRows.toLong
    if (next > Int.MaxValue.toLong) then
      throw new IllegalStateException(s"sort-merge output reached $next rows")
    else next.toInt

  /**
   * An outer count plus one row per left null key, and per right null key when `preserveRight`.
   */
  @static def withNulls(total: Int, leftNulls: Int, rightNulls: Int, preserveRight: Boolean): Int =
    val withLeft = addMatches(total, leftNulls, 1)
    if (preserveRight) then addMatches(withLeft, rightNulls, 1) else withLeft
