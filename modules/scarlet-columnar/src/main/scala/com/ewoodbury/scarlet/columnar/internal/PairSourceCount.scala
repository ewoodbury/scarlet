package com.ewoodbury.scarlet.columnar.internal

/**
 * Count over owned int-pair arrays, on the kernel the SQL count uses.
 *
 * Each visited range wraps its partition arrays as a pair [[ColumnBatch]] without copying them —
 * the zero-copy wrap [[IntTopN.cut]] makes — and counts with [[NarrowPipeline.countKept]]: the
 * chunked [[NarrowPipeline]] kernels the SQL `count` runs, with the typed keeps as narrow kernels
 * and the last one tallying the survivors. A step that reads one column narrows that column; a
 * whole-row step is an arbitrary function the planner cannot name as a column predicate, so the
 * rows it keeps are tallied by a [[NarrowPipeline.RowSink]] over the same pass. The row rules
 * match [[Selection.count]] on a dense range: steps run in order and a failure stops the row. The
 * caller promises every row in the range is present, which is true of an
 * [[com.ewoodbury.scarlet.core.internal.IntPairArrays]] partition. An empty range returns zero,
 * wraps nothing, and does not call a predicate.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object PairSourceCount:

  def count(
      keys: Array[Int],
      values: Array[Int],
      start: Int,
      length: Int,
      steps: List[Selection.Step],
  ): Long =
    Ranges.check(start, length, keys.length)
    Ranges.check(start, length, values.length)
    require(keys.length == values.length, "key and value columns differ in length")
    require(steps.nonEmpty, "a filter stack needs a predicate")
    if (length == 0) then 0L
    else
      val all = Validity.allValid(keys.length)
      val batch = new ColumnBatch(
        Vector(LogicalType.Int32, LogicalType.Int32),
        Vector(Int32Column.of(keys, all, keys.length), Int32Column.of(values, all, keys.length)),
        keys.length,
      )
      val (keeps, rows) = steps.foldRight(
        (List.empty[(Int, Int => Boolean)], List.empty[PairKernel.IntPairPredicate]),
      ) {
        case (Selection.Step.Int32(ordinal, predicate), (ks, rs)) =>
          require(ordinal == 0 || ordinal == 1, s"count ordinal $ordinal is not a pair column")
          ((ordinal, captured(predicate)) :: ks, rs)
        case (Selection.Step.IntPair(predicate), (ks, rs)) =>
          (ks, predicate :: rs)
        case (other, _) =>
          throw new IllegalArgumentException(
            s"count steps are int slots or int pairs, found $other",
          )
      }
      val until = start + length
      rows match
        case Nil => NarrowPipeline.countKept(batch, keeps, start, until)
        case predicates =>
          val sink = new RowCount(predicates)
          NarrowPipeline.foldKept(batch, keeps, start, until, sink)
          sink.total

  /** One function per step, not one per row. A bare trait is wrapped once here. */
  private def captured(predicate: ColumnKernel.Int32Predicate): Int => Boolean =
    predicate match
      case direct: Selection.Int32Function => direct.call
      case other =>
        val fallback = other
        value => fallback(value)

  /**
   * Tallies the rows a whole-row predicate keeps, after the column keeps have narrowed the pass.
   * An owned partition is null-free, so both components are always present.
   */
  private final class RowCount(predicates: List[PairKernel.IntPairPredicate])
      extends NarrowPipeline.RowSink:
    private var kept = 0L

    def add(key: Long, keyPresent: Boolean, value: Long, valuePresent: Boolean): Unit =
      if (keyPresent && valuePresent && predicates.forall(_.apply(key.toInt, value.toInt))) then
        kept += 1L

    def keyColumn(column: Column, from: Int, until: Int): Unit = ()

    /** The rows kept so far. */
    def total: Long = kept
