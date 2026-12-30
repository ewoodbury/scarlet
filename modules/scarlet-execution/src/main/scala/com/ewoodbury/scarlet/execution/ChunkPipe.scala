package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, HeldBytes, JoinProbe, NarrowPipeline}
import com.ewoodbury.scarlet.core.ColumnField

/**
 * What a scan worker does to each batch before it groups the rows: narrow steps, and probes of
 * joins whose other side is already hashed. `from` are the columns of the batches that go in and
 * `fields` those that come out.
 */
private[execution] final class ChunkPipe private (
    val from: Vector[ColumnField],
    val fields: Vector[ColumnField],
    stages: Vector[ChunkPipe.Stage],
):

  def narrow(steps: Vector[Executor.Step]): ChunkPipe =
    if steps.isEmpty then this
    else
      val (out, _) = NarrowPipeline.run(fields, ColumnSlices.empty(fields), steps, 0, 0)
      new ChunkPipe(from, out, stages :+ ChunkPipe.Stage.Narrow(fields, steps))

  def probe(join: JoinProbe, out: Vector[ColumnField]): ChunkPipe =
    new ChunkPipe(from, out, stages :+ ChunkPipe.Stage.Probe(join))

  /** What the joins keep, which is reserved until the pipe is done. Threads may share it. */
  lazy val held: HeldBytes.Arrays =
    HeldBytes.arrays(stages.iterator.collect { case ChunkPipe.Stage.Probe(join) => join.held })

  /** The pipe for one worker. */
  def open(): ChunkPipe.Runner = new ChunkPipe.Runner(stages.map {
    case ChunkPipe.Stage.Narrow(in, steps) =>
      new ChunkPipe.Steps(new NarrowPipeline.Repeated(in, steps))
    case ChunkPipe.Stage.Probe(join) => new ChunkPipe.Joined(join)
  })

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[execution] object ChunkPipe:

  def of(fields: Vector[ColumnField]): ChunkPipe = new ChunkPipe(fields, fields, Vector.empty)

  private enum Stage:
    case Narrow(in: Vector[ColumnField], steps: Vector[Executor.Step])
    case Probe(join: JoinProbe)

  private sealed trait Part:
    def run(batch: ColumnBatch): ColumnBatch

    /** Nothing reads the last result again. */
    def reuse(): Unit

    /** Whether the last result has no array of the batch it came from. */
    def copied: Boolean

  private final class Steps(pipeline: NarrowPipeline.Repeated) extends Part:
    def run(batch: ColumnBatch): ColumnBatch = pipeline.run(batch)
    def reuse(): Unit = pipeline.reuse()
    def copied: Boolean = false

  private final class Joined(join: JoinProbe) extends Part:
    private var fresh = false
    def run(batch: ColumnBatch): ColumnBatch =
      val out = join.run(batch)
      fresh = join.copied(batch, out)
      out
    def reuse(): Unit = ()
    def copied: Boolean = fresh

  final class Runner private[ChunkPipe] (parts: Vector[Part]):

    // How many parts made the last result. The others may still have one that is kept.
    private var ran = 0

    /** The rows that are left of `batch`. An empty result may have any columns. */
    def run(batch: ColumnBatch): ColumnBatch =
      ran = 0
      parts.foldLeft(batch) { (now, part) =>
        if now.length == 0 then now
        else
          ran += 1
          part.run(now)
      }

    /** The caller has read the last result, and keeps none of it. */
    def reuse(): Unit = parts.take(ran).foreach(_.reuse())

    /**
     * The caller keeps the last result. True when it has no array of the batch that went in, so
     * the source may still write there.
     */
    def keep(): Boolean =
      val last = parts.take(ran).lastIndexWhere(_.copied)
      parts.take(last).foreach(_.reuse())
      last >= 0
