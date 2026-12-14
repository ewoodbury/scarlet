package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.ColumnarFallback
import com.ewoodbury.scarlet.core.*

/**
 * Runs [[PhysicalOp.JoinAggBridge]] for one action: each side plan on the execution service, its
 * int-pair partitions as a two-column `(k, v)` wide source, the simplified wide tree over the two
 * sources, then the `(key, sum)` decode.
 *
 * The side plans keep their `filterKeys`/`filterValues`; the base partitions are never read
 * directly. An owned `IntPairArrays` partition becomes primitive columns without a box. A boxed
 * partition unboxes once at the source boundary. The decoded rows are the key column and the `sum`
 * column of the wide output, not the count.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Throw",
  ),
)
private[execution] object JoinAggBridgeRun:

  /** The key column and the `sum` column of the wide output, as `(Int, Long)` rows. */
  def partitions(
      op: PhysicalOp.JoinAggBridge,
      query: QueryContext,
  ): Seq[Partition[(Int, Long)]] =
    runWide(op, query).map { part =>
      Partition(part.data.iterator.map(decodeRow).toVector)
    }

  /** Number of groups. This does not decode the rows. */
  def count(op: PhysicalOp.JoinAggBridge, query: QueryContext): Long =
    runWide(op, query).iterator.map(part => part.data.iterator.size.toLong).sum

  private def runWide(
      op: PhysicalOp.JoinAggBridge,
      query: QueryContext,
  ): Seq[Partition[WideRow]] =
    val sources = op.sides.map(side => pairSource(side, query))
    PhysicalPlanner.partitions(op.rel, sources, query)

  /** One side plan run, then its pair partitions as one `(k, v)` column pair per partition. */
  private def pairSource(side: Plan[?], query: QueryContext): Plan.Source[WideRow] =
    val run = executeSide(side, query)
    val columns =
      if run.isEmpty then Seq(Partition(emptyPairColumns))
      else run.map(part => Partition(pairColumns(part.data)))
    Plan.Source(columns, Plan.SourceDescriptor.Columns)

  private def executeSide(
      side: Plan[?],
      query: QueryContext,
  ): Seq[Partition[?]] =
    ExecutionService.get match
      case svc: DefaultExecutionService => svc.executePartitions(side, query)
      case other =>
        throw new IllegalStateException(
          s"the joinagg bridge requires DefaultExecutionService, found ${other.getClass.getSimpleName}",
        )

  /**
   * One partition of int pairs as two owned columns. The rewrite witnessed every pair present, so
   * a row that is not a present `Int` pair is a broken side, not a zero.
   */
  private def pairColumns(data: Iterable[?]): WideColumns =
    data match
      case owned: IntPairArrays =>
        WideColumns(Vector(WideInput.ints("k", owned.keys), WideInput.ints("v", owned.values)))
      case boxed => boxedPairColumns(boxed)

  private def boxedPairColumns(rows: Iterable[?]): WideColumns =
    val keys = Array.newBuilder[Int]
    val values = Array.newBuilder[Int]
    rows.iterator.foreach { row =>
      row match
        case pair: Tuple2[?, ?] =>
          (pair.productElement(0), pair.productElement(1)) match
            case (key: Int, value: Int) =>
              keys += key
              values += value
            case other => throw brokenPair(other)
        case other => throw brokenPair(other)
    }
    WideColumns(
      Vector(
        WideInput.ints("k", keys.result()),
        WideInput.ints("v", values.result()),
      ),
    )

  private val emptyPairColumns: WideColumns =
    WideColumns(
      Vector(
        WideInput.ints("k", Array.empty[Int]),
        WideInput.ints("v", Array.empty[Int]),
      ),
    )

  private def brokenPair(row: Any): ColumnarFallback =
    new ColumnarFallback(s"a bridge side row is not a present int pair: $row")

  /** The wide output is `(k, count, sum)`; the rows keep the key and the sum. */
  private def decodeRow(row: WideRow): (Int, Long) =
    (row.cells.lift(0), row.cells.lift(2)) match
      case (Some(Cell.Int32(key)), Some(Cell.Int64(sum))) => (key, sum)
      case other =>
        throw new ColumnarFallback(s"the bridge output is (k, count, sum), got $other")
