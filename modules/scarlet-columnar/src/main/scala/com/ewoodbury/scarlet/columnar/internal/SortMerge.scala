package com.ewoodbury.scarlet.columnar.internal

/**
 * In-memory sort-merge inner join of one co-located `Int32` pair partition.
 *
 * Null keys are dropped on both sides before the sort. A null slot stores payload `0`, so a reader
 * that skips the validity bit would match key `0`. The sort orders row indexes with a primitive
 * comparator and then gathers keys and values. It does not box, and it does not read a null
 * payload.
 *
 * The merge walks two cursors. The smaller key advances. On equality, [[groupEnd]] drains the
 * whole equal-key group on both sides, the cartesian product is written, and both cursors advance
 * past those groups. That drain is the only group walk. [[SortMergeRuns]] applies it to the two
 * streams that remain after each spilled side is merged down to one run. Stability is not required
 * for the multiset. This sort is stable so equal keys keep input order.
 *
 * Output columns are `(key, left, right)`, the same schema as the hash join. `build` is the left
 * side and `probe` is the right side. [[joinAll]] zips exchanged partitions by index. An empty
 * partition keeps its index, which is what makes the two sides line up. Each pair is one batch.
 *
 * Outer joins use a separate walk. A null key is not sorted, so it cannot match key `0`. A
 * preserved null key is emitted with a clear bit on the key column. The other value's absence bit
 * is set, and its validity bit stays clear. A null value is a clear validity bit and is copied
 * with the row. It is not an absence bit. A stored `0` stays present. [[leftOuter]],
 * [[rightOuter]], and [[fullOuter]] copy that bit. [[rightOuter]] is [[leftOuter]] on swapped
 * inputs, with the value columns swapped back. [[fullOuter]] emits a group that exists on only one
 * side, and emits both sides when one of them is empty.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object SortMerge:

  def join(build: ColumnBatch, probe: ColumnBatch): ColumnBatch =
    val left = sortedSide(build)
    val right = sortedSide(probe)
    if (left.length == 0 || right.length == 0) then ColumnBatches.emptyIntJoin
    else emit(left, right, matchCount(left, right))

  /**
   * Merge partition `i` of `build` with partition `i` of `probe`. The vectors are the same length,
   * one batch per exchanged bucket, including a bucket with no rows.
   */
  def joinAll(build: Vector[ColumnBatch], probe: Vector[ColumnBatch]): Vector[ColumnBatch] =
    require(
      build.length == probe.length,
      s"partition counts ${build.length} and ${probe.length} differ",
    )
    Vector.tabulate(build.length) { index =>
      val left = build.lift(index).getOrElse {
        throw new IllegalArgumentException(s"missing build partition $index")
      }
      val right = probe.lift(index).getOrElse {
        throw new IllegalArgumentException(s"missing probe partition $index")
      }
      join(left, right)
    }

  /**
   * Left outer join of one co-located partition. A null key does not match. Each left row whose
   * key is missing on the right is emitted once, including a null key, and the right value's
   * absence bit is set. A right null key is dropped. A clear key bit is a null key. The payload is
   * not read. A clear value bit is a null value and is copied. It is not an absence bit. A stored
   * `0` stays present. The inputs are not swapped.
   */
  def leftOuter(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    outer(left, right, preserveRight = false)

  /**
   * Right outer join. Runs [[leftOuter]] with the inputs swapped, then swaps the value columns
   * back to `(key, left, right)`. Absence moves with the left value. A null value is a clear
   * validity bit and moves with its column.
   */
  def rightOuter(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    swapValues(leftOuter(right, left))

  /**
   * Full outer join of one co-located partition. Equal keys emit the cartesian product. A group on
   * only one side emits that side, with the other value absent. A null key on either side is
   * emitted once. An empty side emits every row of the other side. A null value is a clear
   * validity bit and is copied. It is not an absence bit.
   */
  def fullOuter(left: ColumnBatch, right: ColumnBatch): ColumnBatch =
    outer(left, right, preserveRight = true)

  /**
   * Drops null keys and returns the remaining pairs sorted by key. A spilled morsel uses this when
   * the partition was not sorted as one side. Equal keys keep their input order.
   */
  private[scarlet] def sortedPairs(batch: ColumnBatch): ColumnBatch =
    val side = sortedSide(batch)
    if (side.length == 0) then ColumnBatches.emptyIntPairs
    else
      new ColumnBatch(
        pairSchema,
        Vector(
          Int32Column.of(side.keys, Validity.allValid(side.length), side.length),
          Int32Column
            .of(side.values, Validity.fromWords(side.valueWords, side.length), side.length),
        ),
        side.length,
      )

  /** Left outer when `preserveRight` is false. Full outer when it is true. */
  private def outer(
      left: ColumnBatch,
      right: ColumnBatch,
      preserveRight: Boolean,
  ): ColumnBatch =
    // Absence is a missing partner, not a null value. A clear validity bit is copied. Left, right,
    // and full outer all use this walk. Right outer reaches it through [[leftOuter]].
    val leftSide = sortedSide(left)
    val rightSide = sortedSide(right)
    val leftNulls = nullKeys(left)
    val rightNulls = if (preserveRight) then nullKeys(right) else noNulls
    val rows = countOuter(
      leftSide,
      rightSide,
      preserveRight,
      leftNulls.length,
      rightNulls.length,
    )
    if (rows == 0) then ColumnBatches.emptyIntJoin
    else writeOuter(leftSide, rightSide, preserveRight, leftNulls, rightNulls, rows)

  /** Restores `(key, left, right)` after a right outer ran as a left outer on swapped inputs. */
  private[scarlet] def swapValues(batch: ColumnBatch): ColumnBatch =
    ColumnBatches.swapValueColumns(batch)

  private type SortedSide = SortedPairs[Int, Int]

  private val emptySide =
    SortedPairs(Array.emptyIntArray, Array.emptyIntArray, Array.emptyLongArray, 0)

  private val noNulls = NullPairs(Array.emptyIntArray, Array.emptyLongArray, 0)

  private def sortedSide(batch: ColumnBatch): SortedSide =
    val keys = ColumnHash.int32At(batch, 0)
    val values = ColumnHash.int32At(batch, 1)
    require(keys.length == values.length, "key and value columns differ in length")
    val order = SortMergeWalk.presentOrder(keys.validity.words, keys.length)
    if (order.length == 0) then emptySide
    else
      IndexMerge.sort(order) { (src, dst, start, mid, end) =>
        SortMergeWalk.mergeIndices(keys.values, src, dst, start, mid, end)(Integer.compare)
      }
      gather(keys.values, values.values, values.validity.words, order)

  private def gather(keys: Array[Int], values: Array[Int], words: Array[Long], order: Array[Int]) =
    SortMergeWalk.gather(keys, values, words, order)

  private def groupEnd(keys: Array[Int], start: Int, length: Int): Int =
    SortMergeWalk.groupEnd(keys, start, length)(Integer.compare)

  private def matchCount(left: SortedSide, right: SortedSide): Int =
    SortMergeWalk.matchCount(left, right)(Integer.compare, groupEnd)

  private def emit(left: SortedSide, right: SortedSide, rows: Int): ColumnBatch =
    if (rows == 0) then ColumnBatches.emptyIntJoin
    else
      SortMergeWalk.writeInner(left, right, rows, joinSchema)(Integer.compare, groupEnd)(
        k => k,
        Int32Column.of,
        Int32Column.of,
      )

  private def countOuter(l: SortedSide, r: SortedSide, both: Boolean, ln: Int, rn: Int): Int =
    SortMergeWalk.countOuter(l, r, both, ln, rn)(Integer.compare, groupEnd)

  private def writeOuter(
      left: SortedSide,
      right: SortedSide,
      preserveRight: Boolean,
      leftNulls: NullPairs[Int],
      rightNulls: NullPairs[Int],
      rows: Int,
  ): ColumnBatch =
    SortMergeWalk.writeOuter(left, right, preserveRight, leftNulls, rightNulls, rows, joinSchema)(
      Integer.compare,
      groupEnd,
    )(k => k, Int32Column.of, Int32Column.of, Int32Column.withAbsence)

  private def nullKeys(batch: ColumnBatch): NullPairs[Int] =
    val keys = ColumnHash.int32At(batch, 0)
    val values = ColumnHash.int32At(batch, 1)
    require(keys.length == values.length, "key and value columns differ in length")
    SortMergeWalk.nullValues(
      keys.validity.words,
      values.values,
      values.validity.words,
      keys.length,
    )

  private val pairSchema: Vector[LogicalType] =
    Vector(LogicalType.Int32, LogicalType.Int32)

  private val joinSchema: Vector[LogicalType] =
    Vector(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32)
