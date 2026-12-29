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
