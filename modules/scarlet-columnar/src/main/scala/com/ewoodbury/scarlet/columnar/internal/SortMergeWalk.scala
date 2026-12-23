package com.ewoodbury.scarlet.columnar.internal

import scala.annotation.static
import scala.reflect.ClassTag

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
 * One sorted side of a pair sort-merge: present keys of type K in key order with their values of
 * type V.
 */
private[columnar] final class SortedPairs[K, V](
    val keys: Array[K],
    val values: Array[V],
    val valueWords: Array[Long],
    val length: Int,
)

/** Values whose key bit is clear, in input order. The key payload is not kept. */
private[columnar] final class NullPairs[A](
    val values: Array[A],
    val valueWords: Array[Long],
    val length: Int,
)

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

  /* The pair bodies [[SortMerge]] (Int32), [[LongSortMerge]] (Int64) and [[StringSortMerge]]
   * share.
   * Each kind expands them */
  // in its own small methods with its compare, group end and column builders. A side's
  // arrays are read into locals once, so the loops do not re-read the generic fields. They live in
  // this object so a call to addMatches or withNulls needs no inline accessor.

  /** Rows whose key bit is set, in input order. */
  private[columnar] def presentOrder(keyWords: Array[Long], rows: Int): Array[Int] =
    var present = 0
    var row = 0
    while (row < rows) {
      if (Validity.isSet(keyWords, row)) then present += 1
      row += 1
    }
    val order = new Array[Int](present)
    var at = 0
    row = 0
    while (at < present) {
      if (Validity.isSet(keyWords, row)) then
        order(at) = row
        at += 1
      row += 1
    }
    order

  /**
   * First row after the equal-key group that starts at `start`. The side is sorted, so the group
   * is a contiguous run. Callers advance to this index. They do not step inside the group.
   */
  private[columnar] inline def groupEnd[A](keys: Array[A], start: Int, length: Int)(
      inline cmp: (A, A) => Int,
  ): Int =
    val key = keys(start)
    var end = start + 1
    while (end < length && cmp(keys(end), key) == 0) {
      end += 1
    }
    end

  /** One stable merge step of the index sort. `<= 0` keeps the earlier row on equal keys. */
  private[columnar] inline def mergeIndices[A](
      keys: Array[A],
      src: Array[Int],
      dst: Array[Int],
      start: Int,
      mid: Int,
      end: Int,
  )(inline cmp: (A, A) => Int): Unit =
    var left = start
    var right = mid
    var out = start
    while (left < mid && right < end) {
      if (cmp(keys(src(left)), keys(src(right))) <= 0) then
        dst(out) = src(left)
        left += 1
      else
        dst(out) = src(right)
        right += 1
      out += 1
    }
    while (left < mid) {
      dst(out) = src(left)
      left += 1
      out += 1
    }
    while (right < end) {
      dst(out) = src(right)
      right += 1
      out += 1
    }

  private[columnar] inline def gather[K: ClassTag, V: ClassTag](
      keys: Array[K],
      values: Array[V],
      valueWords: Array[Long],
      order: Array[Int],
  ): SortedPairs[K, V] =
    val count = order.length
    val gatheredKeys = new Array[K](count)
    val gatheredValues = new Array[V](count)
    val gatheredWords = Validity.allocate(count)
    var out = 0
    while (out < count) {
      val row = order(out)
      gatheredKeys(out) = keys(row)
      if (Validity.isSet(valueWords, row)) then
        gatheredValues(out) = values(row)
        Validity.setBit(gatheredWords, out)
      out += 1
    }
    SortedPairs(gatheredKeys, gatheredValues, gatheredWords, count)

  /** Null-key values in input order. These rows are not part of the sorted side. */
  private[columnar] inline def nullValues[A: ClassTag](
      keyWords: Array[Long],
      values: Array[A],
      valueWords: Array[Long],
      width: Int,
  ): NullPairs[A] =
    var count = 0
    var row = 0
    while (row < width) {
      if (!Validity.isSet(keyWords, row)) then count += 1
      row += 1
    }
    val kept = new Array[A](count)
    val keptWords = Validity.allocate(count)
    var at = 0
    row = 0
    while (at < count) {
      if (!Validity.isSet(keyWords, row)) then
        if (Validity.isSet(valueWords, row)) then
          kept(at) = values(row)
          Validity.setBit(keptWords, at)
        at += 1
      row += 1
    }
    NullPairs(kept, keptWords, count)

  private[columnar] inline def copyPresent[A](
      values: Array[A],
      words: Array[Long],
      from: Int,
      dest: Array[A],
      destWords: Array[Long],
      at: Int,
  ): Unit =
    if (Validity.isSet(words, from)) then
      dest(at) = values(from)
      Validity.setBit(destWords, at)

  /** Rows the inner join writes: the product of each shared equal-key group. */
  private[columnar] inline def matchCount[K, V](left: SortedPairs[K, V], right: SortedPairs[K, V])(
      inline cmp: (K, K) => Int,
      inline end: (Array[K], Int, Int) => Int,
  ): Int =
    val leftKeys = left.keys
    val rightKeys = right.keys
    val leftLength = left.length
    val rightLength = right.length
    var total = 0
    groups(leftLength, rightLength, tails = false, preserveRight = false)(
      (l, r) => cmp(leftKeys(l), rightKeys(r)),
      end(leftKeys, _, leftLength),
      end(rightKeys, _, rightLength),
    )(
      (_, _) => (),
      (_, _) => (),
      (leftAt, leftEnd, rightAt, rightEnd) =>
        total = addMatches(total, leftEnd - leftAt, rightEnd - rightAt),
    )
    total

  /**
   * Writes the `rows` inner-join rows `(key, left, right)`. Each left row of a group is paired
   * with every right row of that group before the next left row. A null value is copied.
   */
  private[columnar] inline def writeInner[K, C: ClassTag, V: ClassTag](
      left: SortedPairs[K, V],
      right: SortedPairs[K, V],
      rows: Int,
      schema: Vector[LogicalType],
  )(inline cmp: (K, K) => Int, inline end: (Array[K], Int, Int) => Int)(
      inline code: K => C,
      inline keyOf: (Array[C], Validity, Int) => Column,
      inline of: (Array[V], Validity, Int) => Column,
  ): ColumnBatch =
    val leftKeys = left.keys
    val rightKeys = right.keys
    val leftLength = left.length
    val rightLength = right.length
    val leftIn = left.values
    val rightIn = right.values
    val leftInWords = left.valueWords
    val rightInWords = right.valueWords
    val keys = new Array[C](rows)
    val leftValues = new Array[V](rows)
    val rightValues = new Array[V](rows)
    val leftWords = Validity.allocate(rows)
    val rightWords = Validity.allocate(rows)
    var filled = 0
    groups(leftLength, rightLength, tails = false, preserveRight = false)(
      (l, r) => cmp(leftKeys(l), rightKeys(r)),
      end(leftKeys, _, leftLength),
      end(rightKeys, _, rightLength),
    )(
      (_, _) => (),
      (_, _) => (),
      (leftAt, leftEnd, rightAt, rightEnd) => {
        val key = code(leftKeys(leftAt))
        var leftRow = leftAt
        while (leftRow < leftEnd) {
          var rightRow = rightAt
          while (rightRow < rightEnd) {
            keys(filled) = key
            copyPresent(leftIn, leftInWords, leftRow, leftValues, leftWords, filled)
            copyPresent(rightIn, rightInWords, rightRow, rightValues, rightWords, filled)
            filled += 1
            rightRow += 1
          }
          leftRow += 1
        }
      },
    )
    require(filled == rows, s"sort-merge wrote $filled rows and counted $rows")
    new ColumnBatch(
      schema,
      Vector(
        keyOf(keys, Validity.allValid(rows), rows),
        of(leftValues, Validity.fromWords(leftWords, rows), rows),
        of(rightValues, Validity.fromWords(rightWords, rows), rows),
      ),
      rows,
    )

  /** Outer-join row count: every group, matched or not, plus the preserved null keys. */
  private[columnar] inline def countOuter[K, V](
      left: SortedPairs[K, V],
      right: SortedPairs[K, V],
      preserveRight: Boolean,
      leftNulls: Int,
      rightNulls: Int,
  )(inline cmp: (K, K) => Int, inline end: (Array[K], Int, Int) => Int): Int =
    val leftKeys = left.keys
    val rightKeys = right.keys
    val leftLength = left.length
    val rightLength = right.length
    var total = 0
    groups(leftLength, rightLength, tails = true, preserveRight)(
      (l, r) => cmp(leftKeys(l), rightKeys(r)),
      end(leftKeys, _, leftLength),
      end(rightKeys, _, rightLength),
    )(
      (start, end) => total = addMatches(total, end - start, 1),
      (start, end) => total = addMatches(total, end - start, 1),
      (leftAt, leftEnd, rightAt, rightEnd) =>
        total = addMatches(total, leftEnd - leftAt, rightEnd - rightAt),
    )
    withNulls(total, leftNulls, rightNulls, preserveRight)

  /**
   * Writes the `rows` outer-join rows. A one-sided row sets the other value's absence bit; a
   * preserved null key is written with a clear key bit. A clear value bit is copied.
   */
  private[columnar] inline def writeOuter[K, C: ClassTag, V: ClassTag](
      left: SortedPairs[K, V],
      right: SortedPairs[K, V],
      preserveRight: Boolean,
      leftNulls: NullPairs[V],
      rightNulls: NullPairs[V],
      rows: Int,
      schema: Vector[LogicalType],
  )(inline cmp: (K, K) => Int, inline end: (Array[K], Int, Int) => Int)(
      inline code: K => C,
      inline keyOf: (Array[C], Validity, Int) => Column,
      inline of: (Array[V], Validity, Int) => Column,
      inline withAbsence: (Array[V], Validity, Validity, Int) => Column,
  ): ColumnBatch =
    val leftKeys = left.keys
    val rightKeys = right.keys
    val leftLength = left.length
    val rightLength = right.length
    val leftIn = left.values
    val rightIn = right.values
    val leftInWords = left.valueWords
    val rightInWords = right.valueWords
    val keys = new Array[C](rows)
    val leftValues = new Array[V](rows)
    val rightValues = new Array[V](rows)
    val keyWords = Validity.allocate(rows)
    val leftWords = Validity.allocate(rows)
    val rightWords = Validity.allocate(rows)
    val leftAbsence = Validity.allocate(rows)
    val rightAbsence = Validity.allocate(rows)
    var filled = 0

    def emitMatched(leftRow: Int, rightRow: Int): Unit =
      keys(filled) = code(leftKeys(leftRow))
      Validity.setBit(keyWords, filled)
      copyPresent(leftIn, leftInWords, leftRow, leftValues, leftWords, filled)
      copyPresent(rightIn, rightInWords, rightRow, rightValues, rightWords, filled)
      filled += 1

    def emitLeftOnly(leftRow: Int): Unit =
      keys(filled) = code(leftKeys(leftRow))
      Validity.setBit(keyWords, filled)
      copyPresent(leftIn, leftInWords, leftRow, leftValues, leftWords, filled)
      Validity.setBit(rightAbsence, filled)
      filled += 1

    def emitRightOnly(rightRow: Int): Unit =
      keys(filled) = code(rightKeys(rightRow))
      Validity.setBit(keyWords, filled)
      copyPresent(rightIn, rightInWords, rightRow, rightValues, rightWords, filled)
      Validity.setBit(leftAbsence, filled)
      filled += 1

    def emitNull(nulls: NullPairs[V], index: Int, onLeft: Boolean): Unit =
      val destValues = if (onLeft) then leftValues else rightValues
      val destWords = if (onLeft) then leftWords else rightWords
      val otherAbsence = if (onLeft) then rightAbsence else leftAbsence
      copyPresent(nulls.values, nulls.valueWords, index, destValues, destWords, filled)
      Validity.setBit(otherAbsence, filled)
      filled += 1

    groups(leftLength, rightLength, tails = true, preserveRight)(
      (l, r) => cmp(leftKeys(l), rightKeys(r)),
      end(leftKeys, _, leftLength),
      end(rightKeys, _, rightLength),
    )(
      (start, end) => {
        var row = start
        while (row < end) {
          emitLeftOnly(row)
          row += 1
        }
      },
      (start, end) => {
        var row = start
        while (row < end) {
          emitRightOnly(row)
          row += 1
        }
      },
      (leftAt, leftEnd, rightAt, rightEnd) => {
        var leftRow = leftAt
        while (leftRow < leftEnd) {
          var rightRow = rightAt
          while (rightRow < rightEnd) {
            emitMatched(leftRow, rightRow)
            rightRow += 1
          }
          leftRow += 1
        }
      },
    )
    var nullAt = 0
    while (nullAt < leftNulls.length) {
      emitNull(leftNulls, nullAt, onLeft = true)
      nullAt += 1
    }
    if (preserveRight) then
      nullAt = 0
      while (nullAt < rightNulls.length) {
        emitNull(rightNulls, nullAt, onLeft = false)
        nullAt += 1
      }
    require(filled == rows, s"sort-merge wrote $filled rows and counted $rows")
    new ColumnBatch(
      schema,
      Vector(
        keyOf(keys, Validity.fromWords(keyWords, rows), rows),
        outerValue(leftValues, leftWords, leftAbsence, rows)(of, withAbsence),
        outerValue(rightValues, rightWords, rightAbsence, rows)(of, withAbsence),
      ),
      rows,
    )

  /** A value column; it carries the absence words only when some row is absent. */
  private[columnar] inline def outerValue[A](
      values: Array[A],
      words: Array[Long],
      absence: Array[Long],
      rows: Int,
  )(
      inline of: (Array[A], Validity, Int) => Column,
      inline withAbsence: (Array[A], Validity, Validity, Int) => Column,
  ): Column =
    val validity = Validity.fromWords(words, rows)
    if (Validity.anySet(absence, rows)) then
      withAbsence(values, validity, Validity.fromWords(absence, rows), rows)
    else of(values, validity, rows)
