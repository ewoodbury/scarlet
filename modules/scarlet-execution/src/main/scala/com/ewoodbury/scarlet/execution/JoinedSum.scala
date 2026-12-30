package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.internal.{JoinSumColumn, JoinSumProjection, LongSum}
import com.ewoodbury.scarlet.columnar.internal.{
  ColumnBatch,
  ColumnHash,
  ColumnarFallback,
  Int32Column,
  LogicalType,
}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * The typed join-then-sum, stored as columns.
 *
 * `sumJoinLeft`/`sumJoinRight` store a [[Rel.Aggregate]] over the wide [[Rel.Join]] of the two
 * pair scans, so [[Optimize.simplify]] fires [[JoinedGroup]] on it the way the SQL binder fires it
 * on `group by` after a join. Lowering turns each side plan, its filters and key maps included,
 * into a `(k, v)` column source, simplifies the rel, and lowers the wide join and the two per-side
 * groups with [[PhysicalPlanner.physical]]. The per-side shapes are the one-int-key sum-only and
 * count-only lists, which [[WideGroup.listed]] runs on the int-key group kernel; neither side
 * reaches the boxed cell fold.
 *
 * A side the pair kernel declines runs on the execution service and unboxes once at the source
 * boundary. A null key or value is a clear validity bit: a null key is dropped by the side group
 * and never matches, a null measured value counts and is skipped by the sum, so a group whose
 * matched values were all null publishes a null sum; the decode turns that null into the zero a
 * hand-written `toLong` unboxes to.
 *
 * A kernel that declines leaves the plan on the row path: [[lower]] returns [[scala.None]] and the
 * caller runs [[rowPlan]], the witnessed map-then-reduce the move replaced, from rows.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Throw",
  ),
)
private[execution] object JoinedSum:

  /** True when `plan` is the stored column form of a join-then-sum. */
  def matches(plan: Plan[?]): Boolean = plan match
    case Plan.RelOp(
          Rel.Aggregate(
            Rel.Join(
              Rel.Scan(_, _),
              Rel.Scan(_, _),
              JoinKey(0, Vector()),
              JoinKey(0, Vector()),
              _,
              false,
              JoinPlace.Wide,
              _,
            ),
            Vector(0),
            Vector(Measure.Sum(source)),
            None,
          ),
          sources,
        ) =>
      (source == 1 || source == 2) &&
      sources.size == 2 && sources.forall(source => !isWideSource(source))
    case _ => false

  private def isWideSource(source: Plan[?]): Boolean = source match
    case scan: Plan.Source[?] => scan.descriptor eq Plan.SourceDescriptor.Columns
    case _ => false

  /**
   * The wide tree for the plan, with both side plans as `(k, v)` column sources. [[scala.None]]
   * when a side cannot become int pair columns, which leaves the plan on the row path.
   */
  def lower(
      plan: Plan[?],
      lowerChild: Plan[?] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    try
      plan match
        case Plan.RelOp(rel, sources) =>
          (
            sources.lift(0).flatMap(sideSource(_, lowerChild)),
            sources.lift(1).flatMap(sideSource(_, lowerChild)),
          ) match
            case (Some((left, leftRows)), Some((right, rightRows))) =>
              checkWorkingSet(leftRows, rightRows)
              val (op, rest) =
                PhysicalPlanner.physical(Optimize.simplify(rel), Vector(left, right))
              if rest.isEmpty then op else None
            case _ => None
        case _ => None
    catch case _: ColumnarFallback => None

  /**
   * One side plan as a `(k, v)` column source, one partition per batch. A slot-filter stack over
   * an owned int-pair scan encodes in one fused pass ([[IntPairFilterEncode]], the kernel
   * [[RunJoin]] uses), so the side never takes the generic selection-and-compact path; anything
   * else — a bare scan, a boxed side, a non-slot step — stays on [[RunColumns]]. The pair kernel
   * runs first, so a pair stack stays primitive; a side the pair kernel declines runs on the
   * execution service and unboxes once at the source boundary.
   */
  private def sideSource(
      side: Plan[?],
      lowerChild: Plan[?] => Option[PhysicalOp],
  ): Option[(Plan.Source[Row], Int)] =
    val unboxed =
      try
        lowerChild(side)
          .filter(op => op.kind eq PhysicalOp.Kind.Pairs)
          .map(op =>
            IntPairFilterEncode
              .tryBatches(op, Set(0, 1))
              .getOrElse(RunNarrow.batchesOf(RunColumns.interpret(op)))
              .map(batch => Partition(pairColumns(batch))),
          )
      catch case _: ColumnarFallback => None
    unboxed match
      case Some(partitions) if partitions.nonEmpty =>
        Some(
          (Plan.Source(partitions, Plan.SourceDescriptor.Columns), partitions.map(_.data.size).sum),
        )
      case _ =>
        val partitions = runParts(executeSide(side))
        Some(
          (Plan.Source(partitions, Plan.SourceDescriptor.Columns), partitions.map(_.data.size).sum),
        )

  /**
   * Refuses a join-then-sum whose build and grouped tables would exceed
   * `QueryOptions.current.memoryLimitBytes`. The estimate is 48 bytes per input row across both
   * sides, the same floor [[com.ewoodbury.scarlet.columnar.internal.IntLongSort]] uses; an empty
   * side publishes no groups and estimates zero. No limit keeps today's behavior.
   */
  private def checkWorkingSet(leftRows: Int, rightRows: Int): Unit =
    val estimate =
      if (leftRows == 0 || rightRows == 0) then 0L
      else (leftRows + rightRows).toLong * 48L
    QueryOptions.current.memoryLimitBytes.foreach { limit =>
      if estimate > limit then throw new MemoryLimitExceededException(limit, estimate)
    }

  private def runParts(run: Seq[Partition[?]]): Seq[Partition[Row]] =
    if run.isEmpty then Seq(Partition(emptyPairColumns))
    else run.map(part => Partition(pairColumnsData(part.data)))

  private def executeSide(side: Plan[?]): Seq[Partition[?]] =
    ExecutionService.get match
      case svc: DefaultExecutionService =>
        svc.executePartitions(side, PhysicalPlanner.activeQueryContext)
      case other =>
        throw new IllegalStateException(
          s"a join sum side requires DefaultExecutionService, found ${other.getClass.getSimpleName}",
        )

  /** One int-pair batch as two owned columns. A clear bit is a null and stays a clear bit. */
  private def pairColumns(batch: ColumnBatch): WideColumns =
    val keys = intColumn(batch, 0)
    val values = intColumn(batch, 1)
    val keysFull = ColumnHash.fullyPresent(keys)
    val valuesFull = ColumnHash.fullyPresent(values)
    // The batch arrays are the kernel's own fresh output, so the columns share them: the wide
    // scan's encode keeps them and writes neither a value nor a presence bit. A fully present
    // column also tells the encode to skip packing its presence flags.
    WideColumns(
      Vector(
        WideInput.ownedInts("k", rowsOf(keys), presence(keys, keysFull), keysFull),
        WideInput.ownedInts("v", rowsOf(values), presence(values, valuesFull), valuesFull),
      ),
    )

  /** An int column's rows, sliced to its length. A backing array may hold more than the rows. */
  private def rowsOf(column: Int32Column): Array[Int] =
    if column.values.length == column.length then column.values
    else java.util.Arrays.copyOf(column.values, column.length)

  private def intColumn(batch: ColumnBatch, ordinal: Int): Int32Column =
    if batch.schema.lift(ordinal).contains(LogicalType.Int32) then
      ColumnHash.int32At(batch, ordinal)
    else throw new ColumnarFallback(s"a join sum side is not an int pair at column $ordinal")

  /**
   * A column's presence bits. A fully present column shares one all-true bitmap per length; a
   * partial column fills a fresh bitmap in a plain loop, so no row index is boxed.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def presence(column: Int32Column, fullyPresent: Boolean): Array[Boolean] =
    if fullyPresent then sharedAllPresent(column.length)
    else
      val bits = new Array[Boolean](column.length)
      var row = 0
      val length = column.length
      while (row < length)
        bits(row) = column.isValid(row)
        row += 1
      bits

  /**
   * One all-true bitmap per length, shared by every fully present column of that length.
   * [[WideInput.ownedInts]] never clones or writes it, and the wide path only reads presence.
   */
  private val allPresentByLength = new java.util.concurrent.ConcurrentHashMap[Int, Array[Boolean]]

  private def sharedAllPresent(length: Int): Array[Boolean] =
    allPresentByLength.computeIfAbsent(
      length,
      size =>
        val bits = new Array[Boolean](size)
        java.util.Arrays.fill(bits, true)
        bits,
    )

  /**
   * One side partition as two owned columns. Owned arrays stay primitive; boxed rows unbox once,
   * and a null component is a clear bit.
   */
  private def pairColumnsData(data: Iterable[?]): WideColumns =
    data match
      case owned: IntPairArrays =>
        WideColumns(Vector(WideInput.ints("k", owned.keys), WideInput.ints("v", owned.values)))
      case boxed => boxedPairColumns(boxed)

  @SuppressWarnings(
    Array("org.wartremover.warts.MutableDataStructures", "org.wartremover.warts.Var"),
  )
  private def boxedPairColumns(rows: Iterable[?]): WideColumns =
    val keys = Array.newBuilder[Int]
    val values = Array.newBuilder[Int]
    val keyBits = Array.newBuilder[Boolean]
    val valueBits = Array.newBuilder[Boolean]
    var keysFull = true
    var valuesFull = true
    rows.iterator.foreach { row =>
      row match
        case pair: Tuple2[?, ?] =>
          (pair.productElement(0), pair.productElement(1)) match
            case (key: Int, value: Int) =>
              keys += key
              values += value
              keyBits += true
              valueBits += true
            case (null, value: Int) =>
              keys += 0
              values += value
              keyBits += false
              valueBits += true
              keysFull = false
            case (key: Int, null) =>
              keys += key
              values += 0
              keyBits += true
              valueBits += false
              valuesFull = false
            case (null, null) =>
              keys += 0
              values += 0
              keyBits += false
              valueBits += false
              keysFull = false
              valuesFull = false
            case other => throw brokenPair(other)
        case other => throw brokenPair(other)
    }
    // The builder arrays are freshly written and nothing else holds them, so the columns own
    // them without a clone.
    WideColumns(
      Vector(
        WideInput.ownedInts("k", keys.result(), keyBits.result(), keysFull),
        WideInput.ownedInts("v", values.result(), valueBits.result(), valuesFull),
      ),
    )

  private def brokenPair(row: Any): ColumnarFallback =
    new ColumnarFallback(s"a join sum side row is not an int pair: $row")

  private val emptyPairColumns: WideColumns =
    WideColumns(
      Vector(
        WideInput.ints("k", Array.empty[Int]),
        WideInput.ints("v", Array.empty[Int]),
      ),
    )

  /** The decoded groups, as `(key, sum)` rows. A null sum is the zero of null measured values. */
  def partitions(op: PhysicalOp, query: QueryContext): Seq[Partition[(Int, Long)]] =
    Executor
      .partitions(op, query)
      .map(part => Partition(part.data.iterator.map(decodeRow).toVector))

  /** The first `n` groups, in partition order. */
  def take(op: PhysicalOp, query: QueryContext, n: Int): Seq[(Int, Long)] =
    partitions(op, query).iterator.flatMap(_.data.iterator).take(n).toVector

  private def decodeRow(row: Row): (Int, Long) =
    (row.cells.lift(0), row.cells.lift(2)) match
      case (Some(Cell.Int32(key)), Some(Cell.Int64(sum))) => (key, sum)
      case (Some(Cell.Int32(key)), Some(Cell.Null)) => (key, 0L)
      case other =>
        throw new ColumnarFallback(s"the join sum output is (k, count, sum), got $other")

  /**
   * The row-path plan this column form stores: the witnessed map-then-reduce over the int inner
   * join the move replaced. The dispatch runs it when a kernel declines, so the rows are the row
   * path's.
   */
  def rowPlan(plan: Plan[?]): Plan[(Int, Long)] = plan match
    case Plan.RelOp(
          Rel.Aggregate(
            Rel.Join(_, _, _, _, broadcast, false, JoinPlace.Wide, _),
            Vector(0),
            Vector(Measure.Sum(source)),
            None,
          ),
          Vector(left, right),
        ) =>
      val hint = Option.when(broadcast.contains(true))(JoinHint.Broadcast)
      val join = TypedJoin.plan[(Int, (Int, Int))](left, right, JoinPlace.Inner, hint)
      val projection = new JoinSumProjection[(Int, (Int, Int))](
        if source == 1 then JoinSumColumn.Left else JoinSumColumn.Right,
        summon[(Int, (Int, Int)) =:= (Int, (Int, Int))],
      )
      TypedAggregate.reduce(Plan.MapOp(join, projection), LongSum)
    case _ =>
      throw new IllegalArgumentException("a join sum row plan is a join-then-sum column plan")
