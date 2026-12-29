package com.ewoodbury.scarlet.columnar.internal

/**
 * Rows that did not fit in memory, split on their keys into [[SpillParts.Width]] files. All rows
 * of one key go to one file. Several threads may [[add]] at once.
 *
 * `level` counts how often these rows were split before. Each level reads other bits of the key
 * hash, so a part that is still too large splits again.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class SpillParts(store: SpillStore, keys: Vector[Int], level: Int):

  private final class Part:
    private var writer = Option.empty[SpillWriter]

    def write(rows: ColumnBatch): Unit = synchronized {
      val open = writer.getOrElse {
        val opened = store.openPacked(rows.schema)
        writer = Some(opened)
        opened
      }
      open.write(rows)
    }

    def finish(): Option[SpillFile] = synchronized {
      val file = writer.flatMap(_.finish())
      writer = None
      file
    }

  private val parts = Vector.fill(SpillParts.Width)(new Part)

  def add(batch: ColumnBatch): Unit =
    // One slice at a time, so that writing rows out takes little memory on top of the rows.
    ColumnBatches.slice(batch, SpillParts.SliceRows).foreach { slice =>
      if slice.length > 0 then
        val split = DirectScatter.directPublish(Vector(slice), SpillParts.Width, 1)(
          SpillParts.route(_, keys, level),
        )
        split.zip(parts).foreach((rows, part) => if rows.length > 0 then part.write(rows))
    }

  /** The files that hold rows. Nothing may be added after this. */
  def finish(): Vector[SpillFile] = parts.flatMap(_.finish())

private[scarlet] object SpillParts:

  private val Bits = 5

  /** Files that one split writes. */
  val Width: Int = 1 << Bits

  /** Levels that each read bits of the hash that no other one reads. */
  val Levels: Int = 31 / Bits

  private val SliceRows = 65536

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def route(
      batch: ColumnBatch,
      keys: Vector[Int],
      level: Int,
  ): (Array[Int], Array[Int]) =
    val hashAt = KeyHash.of(batch, keys)
    val to = new Array[Int](batch.length)
    val counts = new Array[Int](Width)
    var row = 0
    while row < to.length do
      val part = (hashAt(row) >>> (level * Bits)) & (Width - 1)
      to(row) = part
      counts(part) += 1
      row += 1
    (to, counts)
