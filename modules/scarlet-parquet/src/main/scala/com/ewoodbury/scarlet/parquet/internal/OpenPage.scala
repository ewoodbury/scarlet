package com.ewoodbury.scarlet.parquet.internal

/**
 * The bytes of one data page, which end where `bytes` ends. A long Snappy page is decompressed
 * only as far as some reader needs it. Several workers may read the page at once: the bytes before
 * [[ready]] never change, and one worker at a time adds to them.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class OpenPage private (
    val bytes: Array[Byte],
    spares: PageSpares,
    private var packed: Array[Byte],
    from: Int,
):
  import OpenPage.*

  private val snappy = new SnappyPage
  @volatile private var done = from

  /** The bytes before this index are decompressed. */
  def ready: Int = done

  /** Decompresses at least up to index `goal`, and returns [[ready]]. */
  def fill(goal: Int): Int =
    if done < goal then
      synchronized {
        if done < goal then
          snappy.fill(goal)
          done = snappy.ready
          if done == bytes.length then endPacked()
      }
    done

  /* `marks(k)` is where value `k * MarkStep` of a page of texts starts. The first `marked` are
   * set. */
  private val marksLock = new Object
  @volatile private var marks = Array.emptyIntArray
  @volatile private var marked = 0

  /**
   * Notes that text `value` starts at `at`. Each text starts where the one before it ends, so a
   * worker that skips to its rows would otherwise read every length that another has read.
   */
  def mark(value: Int, at: Int): Unit =
    if value == marked * MarkStep then
      marksLock.synchronized {
        if value == marked * MarkStep then
          if marked == marks.length then
            marks = java.util.Arrays.copyOf(marks, math.max(marked * 2, 32))
          marks(marked) = at
          marked += 1
      }

  /** The last marked text that is not after `value`, or -1. */
  def markBefore(value: Int): Int =
    val known = marked
    if known == 0 then -1 else math.min(value / MarkStep, known - 1) * MarkStep

  /** Where text `value`, from [[markBefore]], starts. */
  def markedAt(value: Int): Int = marks(value / MarkStep)

  /** Gives the arrays back. Nothing reads the page after this. */
  def close(): Unit =
    spares.give(bytes)
    endPacked()

  private def endPacked(): Unit =
    val held = packed
    packed = Array.emptyByteArray
    snappy.close()
    spares.give(held)

private[parquet] object OpenPage:

  final val MarkStep: Int = 1024

  /** A page that is all there. */
  def whole(bytes: Array[Byte], spares: PageSpares): OpenPage =
    new OpenPage(bytes, spares, Array.emptyByteArray, bytes.length)

  /** The last `size` bytes of `out`, which the first `stored` bytes of `packed` decompress to. */
  def snappy(
      packed: Array[Byte],
      stored: Int,
      out: Array[Byte],
      size: Int,
      spares: PageSpares,
  ): OpenPage =
    val page = new OpenPage(out, spares, packed, out.length - size)
    page.snappy.open(packed, stored, out, out.length - size, size)
    page
