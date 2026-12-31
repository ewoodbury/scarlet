package com.ewoodbury.scarlet.columnar.internal

import scala.reflect.ClassTag

/**
 * Per-kind bucket scatter for [[HashExchange]]: distributes one column into per-partition columns
 * according to a destination array, preserving each kind's validity and values. Moved from
 * `HashExchange` along the scatter seam; no behavior change.
 */

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object HashScatter:

  def scatter(column: Column, dest: Array[Int], counts: Array[Int]): Vector[Column] =
    column match
      case int32: Int32Column => scatterInt32(int32, dest, counts)
      case int64: Int64Column => scatterInt64(int64, dest, counts)
      case float64: Float64Column => scatterFloat64(float64, dest, counts)
      case float32: Float32Column => scatterFloat32(float32, dest, counts)
      case bool: BoolColumn => scatterBool(bool, dest, counts)
      case utf8: DictUtf8Column => scatterUtf8(utf8, dest, counts)
      case decimal: DecimalColumn => scatterDecimal(decimal, dest, counts)
      case date: DateColumn =>
        scatterValues(date.values, date.validity, dest, counts, dest.length, s => s)(DateColumn.of)
      case stamp: TimestampColumn =>
        scatterValues(stamp.values, stamp.validity, dest, counts, dest.length, s => s)(
          TimestampColumn.of,
        )
      case time: TimeColumn =>
        scatterValues(time.values, time.validity, dest, counts, dest.length, s => s)(TimeColumn.of)
      case binary: BinaryColumn =>
        scatterIndexed(dest, counts)((indices, count) =>
          BinaryColumn.gather(binary, indices, count, count),
        )
      case uuid: UuidColumn =>
        scatterIndexed(dest, counts)((indices, count) =>
          UuidColumn.gather(uuid, indices, count, count),
        )
      case nested: NestedColumn =>
        scatterIndexed(dest, counts)((indices, count) =>
          NestedColumn.gather(nested, indices, count, count),
        )

  /* The scatter fills one index array per part by slot; a while loop avoids an iterator
   * allocation. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def scatterIndexed(
      dest: Array[Int],
      counts: Array[Int],
  )(gather: (Array[Int], Int) => Column): Vector[Column] =
    val indices = counts.map(count => new Array[Int](count))
    val cursor = new Array[Int](counts.length)
    var slot = 0
    while (slot < dest.length) {
      val part = dest(slot)
      if (part >= 0) then
        indices(part)(cursor(part)) = slot
        cursor(part) += 1
      slot += 1
    }
    indices.indices.map(part => gather(indices(part), counts(part))).toVector

  def scatterInt32(c: Int32Column, dest: Array[Int], counts: Array[Int]): Vector[Column] =
    scatterValues(c.values, c.validity, dest, counts, dest.length, s => s)(Int32Column.of)

  def scatterInt64(c: Int64Column, dest: Array[Int], counts: Array[Int]): Vector[Column] =
    scatterValues(c.values, c.validity, dest, counts, dest.length, s => s)(Int64Column.of)

  def scatterFloat64(
      c: Float64Column,
      dest: Array[Int],
      counts: Array[Int],
  ): Vector[Column] =
    scatterValues(c.values, c.validity, dest, counts, dest.length, s => s)(Float64Column.of)

  def scatterFloat32(
      c: Float32Column,
      dest: Array[Int],
      counts: Array[Int],
  ): Vector[Column] =
    scatterValues(c.values, c.validity, dest, counts, dest.length, s => s)(Float32Column.of)

  def scatterBool(c: BoolColumn, dest: Array[Int], counts: Array[Int]): Vector[Column] =
    scatterValues(c.values, c.validity, dest, counts, dest.length, s => s)(BoolColumn.of)

  /** The dictionary is shared. */
  def scatterUtf8(
      c: DictUtf8Column,
      dest: Array[Int],
      counts: Array[Int],
  ): Vector[Column] =
    scatterValues(c.codes, c.validity, dest, counts, dest.length, s => s)(
      c.withCodes(_, _, _),
    )

  def scatterDecimal(
      c: DecimalColumn,
      dest: Array[Int],
      counts: Array[Int],
  ): Vector[Column] =
    if c.isWide then
      scatterIndexed(dest, counts)((indices, count) =>
        DecimalColumn.gather(c, indices, count, count),
      )
    else
      scatterValues(c.values, c.validity, dest, counts, dest.length, s => s)(
        DecimalColumn.trusted(c.precision, c.scale, _, _, _),
      )

  /** Same builders as [[scatterInt32]]. Each read is `values(rows(slot))`. */
  inline def scatterValues[A: ClassTag](
      values: Array[A],
      validity: Validity,
      dest: Array[Int],
      counts: Array[Int],
      slots: Int,
      inline rowOf: Int => Int,
  )(inline build: (Array[A], Validity, Int) => Column): Vector[Column] =
    val allPresent = Validity.livePresent(validity, values.length)
    if counts.length == 2 then
      val out0 = new Array[A](counts(0))
      val out1 = new Array[A](counts(1))
      var slot = 0
      if allPresent then
        var at0 = 0
        var at1 = 0
        while (slot < slots) do
          val part = dest(slot)
          if (part == 0) then
            out0(at0) = values(rowOf(slot))
            at0 += 1
          else if (part == 1) then
            out1(at1) = values(rowOf(slot))
            at1 += 1
          slot += 1
        Vector(
          build(out0, Validity.allValid(counts(0)), counts(0)),
          build(out1, Validity.allValid(counts(1)), counts(1)),
        )
      else
        val bits = validity.words
        val w0 = Validity.allocate(counts(0))
        val w1 = Validity.allocate(counts(1))
        var at0 = 0
        var at1 = 0
        while (slot < slots) do
          val part = dest(slot)
          if (part == 0) then
            val row = rowOf(slot)
            out0(at0) = values(row)
            if (Validity.isSet(bits, row)) then Validity.setBit(w0, at0)
            at0 += 1
          else if (part == 1) then
            val row = rowOf(slot)
            out1(at1) = values(row)
            if (Validity.isSet(bits, row)) then Validity.setBit(w1, at1)
            at1 += 1
          slot += 1
        Vector(
          build(out0, Validity.fromWords(w0, counts(0)), counts(0)),
          build(out1, Validity.fromWords(w1, counts(1)), counts(1)),
        )
    else
      val outputs = counts.map(count => new Array[A](count))
      val words =
        if allPresent then Array.empty[Array[Long]]
        else counts.map(count => Validity.allocate(count))
      val cursor = new Array[Int](counts.length)
      var slot = 0
      if allPresent then
        // Present rows need no validity copy; every bucket is all-valid.
        while (slot < slots) do
          val part = dest(slot)
          if (part >= 0) then
            val at = cursor(part)
            outputs(part)(at) = values(rowOf(slot))
            cursor(part) = at + 1
          slot += 1
      else
        val bits = validity.words
        while (slot < slots) do
          val part = dest(slot)
          if (part >= 0) then
            val at = cursor(part)
            val row = rowOf(slot)
            outputs(part)(at) = values(row)
            if (Validity.isSet(bits, row)) then Validity.setBit(words(part), at)
            cursor(part) = at + 1
          slot += 1
      outputs.indices.map { part =>
        val bucketValidity =
          if allPresent then Validity.allValid(counts(part))
          else Validity.fromWords(words(part), counts(part))
        build(outputs(part), bucketValidity, counts(part))
      }.toVector
