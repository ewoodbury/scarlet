package com.ewoodbury.scarlet.columnar.internal

/**
 * Distinct of one `Float32` column.
 *
 * Scatter uses the canonical bits, then each partition keeps one copy. `-0.0f` shares `0.0f`'s
 * bucket and set slot. Every `NaN` is kept. One null is one clear bit.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object Float32Distinct:

  def apply(batches: Vector[ColumnBatch], partitions: Int): Vector[ColumnBatch] =
    DistinctKernel.bucketed(batches, partitions, Float32Codec.empty, dedupe)(
      scatter(_, partitions),
    )

  private def dedupe(batch: ColumnBatch): ColumnBatch =
    val keys = float32(batch)
    val values = keys.values
    val words = keys.validity.words
    val rows = batch.length
    val out = new Array[Float](rows)
    val outWords = new Array[Long]((rows + 63) >>> 6)
    val table = new DistinctKernel.IntSet(rows)
    var hasNull = false
    var written = 0
    var row = 0
    while (row < rows) do
      if (Validity.isSet(words, row)) then
        val value = values(row)
        val keep =
          if (java.lang.Float.isNaN(value)) then true
          else table.add(canonicalBits(value))
        if (keep) then
          out(written) = value
          Validity.setBit(outWords, written)
          written += 1
      else if (!hasNull) then
        hasNull = true
        out(written) = 0.0f
        written += 1
      row += 1
    publish(batch, out, outWords, written)

  /** `-0.0f` bits are `Integer.MinValue`. Scala `==` treats that value as `0.0f`. */
  private def canonicalBits(value: Float): Int =
    val bits = java.lang.Float.floatToIntBits(value)
    if (bits == Integer.MIN_VALUE) then 0 else bits

  private def scatter(batch: ColumnBatch, partitions: Int): Vector[ColumnBatch] =
    val keys = float32(batch)
    val rows = batch.length
    if (partitions == 1) then Vector(batch)
    else
      val dest = new Array[Int](rows)
      val counts = new Array[Int](partitions)
      val values = keys.values
      val words = keys.validity.words
      var row = 0
      while (row < rows) do
        val part =
          if (Validity.isSet(words, row)) then
            Math.floorMod(Integer.hashCode(canonicalBits(values(row))), partitions)
          else 0
        dest(row) = part
        counts(part) += 1
        row += 1
      val outputs = counts.map(count => new Array[Float](count))
      val outWords = counts.map(count => Validity.allocate(count))
      val cursor = new Array[Int](partitions)
      row = 0
      while (row < rows) do
        val part = dest(row)
        val at = cursor(part)
        outputs(part)(at) = values(row)
        if (Validity.isSet(words, row)) then Validity.setBit(outWords(part), at)
        cursor(part) = at + 1
        row += 1
      Vector.tabulate(partitions) { part =>
        val column = Float32Column.of(
          outputs(part),
          Validity.fromWords(outWords(part), counts(part)),
          counts(part),
        )
        new ColumnBatch(batch.schema, Vector(column), counts(part))
      }

  private def publish(
      batch: ColumnBatch,
      out: Array[Float],
      outWords: Array[Long],
      written: Int,
  ): ColumnBatch =
    val trimmed = out.slice(0, written)
    val trimmedWords =
      if (written == 0) then Validity.allocate(0) else outWords.slice(0, (written + 63) >>> 6)
    val validity = Validity.fromWords(trimmedWords, written)
    new ColumnBatch(batch.schema, Vector(Float32Column.of(trimmed, validity, written)), written)

  private def float32(batch: ColumnBatch): Float32Column =
    ColumnKernel.columnAt(batch, 0) match
      case column: Float32Column => column
      case other =>
        throw new IllegalArgumentException(
          s"column 0 is ${other.logicalType}, expected Float32",
        )
