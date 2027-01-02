package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, ColumnBatches, SpillParts, WideBags}
import com.ewoodbury.scarlet.core.ColumnField

/**
 * Distinct, INTERSECT and EXCEPT of rows that do not fit in memory. A row is a group whose keys
 * are all its columns, so [[GroupSpill]] does the work. The order of the rows is not kept.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[execution] object BagSpill:

  /** Each row once. */
  def distinct(rows: Vector[ColumnBatch], width: Int, query: QueryContext): Vector[ColumnBatch] =
    merged(Vector(rows.iterator), width, identity, query)(identity)

  /** Gives `seen` each row once, in many batches from several threads. */
  def eachDistinct(rows: Vector[ColumnBatch], width: Int, query: QueryContext)(
      seen: ColumnBatch => Unit,
  ): Unit =
    def taken(bag: ColumnBatch): ColumnBatch =
      seen(bag)
      ColumnBatches.copyRange(bag, 0, 0)
    val _ = merged(Vector(rows.iterator), width, taken, query)(identity)

  /** The rows of both sides, each as often as `copies` says for how often the sides have it. */
  def counted(
      left: Vector[ColumnBatch],
      right: Vector[ColumnBatch],
      width: Int,
      query: QueryContext,
  )(copies: (Long, Long) => Long): Vector[ColumnBatch] =
    val sides = Vector(
      left.iterator.map(WideBags.counted(_, 1L, 0L)),
      right.iterator.map(WideBags.counted(_, 0L, 1L)),
    )
    merged(sides, width, WideBags.wanted(_, width)(copies), query) { bags =>
      val results = new SpilledRows(query)
      try
        val most = math.max(query.conf.columnarBatchSize, 1)
        bags.foreach { bag =>
          query.token.foreach(_.throwIfCancelled())
          WideBags.expand(bag, width, most)(copies)(results.add)
        }
        results.batches
      finally results.close()
    }

  private def merged(
      sides: Vector[Iterator[ColumnBatch]],
      width: Int,
      wanted: ColumnBatch => ColumnBatch,
      query: QueryContext,
  )(result: Vector[ColumnBatch] => Vector[ColumnBatch]): Vector[ColumnBatch] =
    val spill = new GroupSpill(
      width,
      WideBags.merge(_, width),
      groups => (Vector.empty[ColumnField], wanted(groups)),
      query,
    )
    val workers = math.max(query.conf.threadPoolSize, 1)
    try
      sides.foreach { side =>
        val slices =
          side.flatMap(ColumnBatches.slice(_, SpillParts.SliceRows)).filter(_.length > 0)
        together(slices).grouped(workers).foreach { some =>
          val _ = query.mapMorsels(some.toVector, workers) { (_, slices) =>
            // Rows that repeat close to each other are written once.
            spill.add(Vector(WideBags.merge(slices, width)))
          }
        }
      }
      val bags = spill.finish()._2
      query.memory.holding(bags.iterator)(result(bags))
    finally spill.close()

  /** Small batches in groups, so that a file does not get a few rows at a time. */
  private def together(batches: Iterator[ColumnBatch]): Iterator[Vector[ColumnBatch]] =
    val from = batches.buffered
    Iterator.unfold(from) { from =>
      Option.when(from.hasNext) {
        var rows = 0
        val some = Vector.newBuilder[ColumnBatch]
        while from.headOption.exists(next =>
            rows == 0 || rows + next.length <= SpillParts.SliceRows,
          )
        do
          val next = from.next()
          some += next
          rows += next.length
        (some.result(), from)
      }
    }
