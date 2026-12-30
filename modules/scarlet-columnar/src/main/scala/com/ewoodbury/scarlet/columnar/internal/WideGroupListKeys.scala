package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Growable open-addressed key tables behind [[WideGroupList]]. First-seen order is kept in
 * `order`, and a null key gets the one null slot.
 */
private[scarlet] object WideGroupListKeys:

  /** Open-addressed long keys. `ordered` is first-seen, not slot order. */
  private[scarlet] final class LongKeys(rows: Int):
    private val cap = ColumnHash.tableSize(math.max(rows, 1))
    private val mask = cap - 1
    private val keys = new Array[Long](cap)
    private val present = new Array[Boolean](cap)
    private val used = new Array[Boolean](cap)
    private val order = new Array[Long](cap)
    private val count = new Array[Int](1)
    private val nullIndex = Array.fill(1)(-1)
    private val nullOrder = Array.fill(1)(-1)

    def slot(key: Long): Int =
      @tailrec
      def probe(index: Int): Int =
        if used(index) && (!present(index) || keys(index) != key) then probe((index + 1) & mask)
        else index
      val index = probe(ColumnHash.mixLong(key) & mask)
      if !used(index) then
        used(index) = true
        present(index) = true
        keys(index) = key
        order(count(0)) = key
        count(0) += 1
      index

    /** The one slot for null keys, appended to `order` on first use. */
    def nullSlot(): Int =
      if (nullIndex(0) >= 0) then nullIndex(0)
      else
        @tailrec
        def firstFree(index: Int): Int =
          if used(index) then firstFree(index + 1) else index
        val index = firstFree(0)
        used(index) = true
        keys(index) = 0L
        nullOrder(0) = count(0)
        order(count(0)) = 0L
        count(0) += 1
        nullIndex(0) = index
        index

    def ordered: Array[Long] = Arrays.copyOf(order, count(0))

    /** The `order` position of the null group, or -1 when no null key was seen. */
    def nullPosition: Int = nullOrder(0)

    def slots: Array[Int] =
      val found = new Array[Int](count(0))
      @tailrec
      def copy(row: Int): Unit =
        if row < count(0) then
          found(row) = if (row == nullOrder(0)) then nullIndex(0) else find(order(row))
          copy(row + 1)
      copy(0)
      found

    private def find(key: Long): Int =
      @tailrec
      def walk(index: Int): Int =
        if !present(index) || keys(index) != key then walk((index + 1) & mask) else index
      walk(ColumnHash.mixLong(key) & mask)

  /** Open-addressed string keys. Equal strings from later batches join the first group. */
  private[scarlet] final class TextKeys(rows: Int):
    private val cap = ColumnHash.tableSize(math.max(rows, 1))
    private val mask = cap - 1
    private val texts = new Array[String](cap)
    private val hashes = new Array[Int](cap)
    private val present = new Array[Boolean](cap)
    private val used = new Array[Boolean](cap)
    private val order = new Array[String](cap)
    private val count = new Array[Int](1)
    private val nullIndex = Array.fill(1)(-1)
    private val nullOrder = Array.fill(1)(-1)

    def slot(text: String): Int =
      val hash = text.hashCode
      @tailrec
      def probe(index: Int): Int =
        if used(index) && (!present(index) || !(hashes(index) == hash && texts(index) == text))
        then probe((index + 1) & mask)
        else index
      val index = probe(ColumnHash.mixHash(hash) & mask)
      if !used(index) then
        used(index) = true
        present(index) = true
        hashes(index) = hash
        texts(index) = text
        order(count(0)) = text
        count(0) += 1
      index

    /** The one slot for null keys, appended to `order` on first use. */
    def nullSlot(): Int =
      if (nullIndex(0) >= 0) then nullIndex(0)
      else
        @tailrec
        def firstFree(index: Int): Int =
          if used(index) then firstFree(index + 1) else index
        val index = firstFree(0)
        used(index) = true
        texts(index) = ""
        nullOrder(0) = count(0)
        order(count(0)) = ""
        count(0) += 1
        nullIndex(0) = index
        index

    def ordered: Array[String] = Arrays.copyOf(order, count(0))

    /** The `order` position of the null group, or -1 when no null key was seen. */
    def nullPosition: Int = nullOrder(0)

    def slots: Array[Int] =
      val found = new Array[Int](count(0))
      @tailrec
      def copy(row: Int): Unit =
        if row < count(0) then
          found(row) = if (row == nullOrder(0)) then nullIndex(0) else find(order(row))
          copy(row + 1)
      copy(0)
      found

    private def find(text: String): Int =
      val hash = text.hashCode
      @tailrec
      def walk(index: Int): Int =
        if !present(index) || !(hashes(index) == hash && texts(index) == text) then
          walk((index + 1) & mask)
        else index
      walk(ColumnHash.mixHash(hash) & mask)

  /**
   * Open-addressed count of int, long, and string keys. Groups are dense and first-seen. The hash
   * table is at least twice the input rows, so a probe finds an empty slot.
   */
  private[scarlet] final class CountKeys(
      rows: Int,
      ordinals: Array[Int],
      tags: Array[Int],
      kinds: Array[ColumnKind],
  ):
    private val intTag = 1
    private val longTag = 2
    private val textTag = 3
    private val decimalTag = 4
    private val precisions = kinds.map {
      case ColumnKind.Decimal(precision, _) => precision
      case _ => 0
    }
    private val scales = kinds.map {
      case ColumnKind.Decimal(_, scale) => scale
      case _ => 0
    }
    private val width = ordinals.length
    private val cap = ColumnHash.tableSize(rows)
    private val mask = cap - 1
    private val slots = new Array[Int](cap)
    private val used = new Array[Int](1)
    private val counts = new Array[Long](rows)
    // A string key is the id its table gave the string, so rows and groups compare ids.
    private val texts = Array.fill(width)(DictUtf8Column.Words.empty)
    private val numbers = Array.fill(width)(new Array[Long](rows))
    private val presents = Array.fill(width)(new Array[Boolean](rows))
    private val scratchNum = new Array[Long](width)
    private val scratchPresent = new Array[Boolean](width)
    private val emptyInts = new Array[Int](0)
    private val emptyLongs = new Array[Long](0)
    private val emptyText = Texts.empty
    private val lastDict = Array.fill(width)(emptyText)
    private val lastIds = Array.fill(width)(emptyInts)

    def absorb(batch: ColumnBatch): Unit =
      val prepared = prepare(batch)
      note(prepared, batch.length, 0)

    def emit(out: Vector[ColumnField]): ColumnBatch =
      val n = used(0)
      require(out.length == width + 1, s"count output width ${out.length} is not ${width + 1}")
      checkFields(out, 0)
      val columns = new Array[Column](width + 1)
      writeKeys(columns, n, 0)
      val count = Arrays.copyOf(counts, n)
      columns(width) = Int64Column.of(count, Validity.allValid(n), n)
      val listed = columns.toVector
      new ColumnBatch(listed.map(_.logicalType), listed, n)

    @tailrec
    private def note(prepared: Prepared, live: Int, row: Int): Unit =
      if row < live then
        if load(prepared, row, 0) then place()
        note(prepared, live, row + 1)

    private def place(): Unit =
      val index = probe(mixParts(0, 0) & mask)
      val occupied = slots(index)
      if occupied == 0 then insert(index)
      else counts(occupied - 1) += 1L

    @tailrec
    private def probe(index: Int): Int =
      val occupied = slots(index)
      if occupied == 0 || sameGroup(occupied - 1, 0) then index
      else probe((index + 1) & mask)

    private def insert(index: Int): Unit =
      val group = used(0)
      copyParts(group, 0)
      counts(group) = 1L
      used(0) = group + 1
      slots(index) = group + 1

    @tailrec
    private def load(prepared: Prepared, row: Int, key: Int): Boolean =
      if key == width then true
      else
        val present = Validity.isSet(prepared.words(key), row)
        scratchPresent(key) = present
        if present then remember(prepared, row, key)
        else scratchNum(key) = 0L
        load(prepared, row, key + 1)

    private def remember(prepared: Prepared, row: Int, key: Int): Unit =
      if tags(key) == textTag then
        val code = prepared.codes(key)(row)
        val ids = prepared.ints(key)
        if ids(code) == 0 then
          val dictionary = prepared.dict(key)
          val hash = DictUtf8Column.hashAt(prepared.hashes(key), dictionary, code)
          ids(code) = texts(key).intern(dictionary, code, hash) + 1
        scratchNum(key) = ids(code).toLong
      else if tags(key) == intTag then scratchNum(key) = prepared.ints(key)(row).toLong
      else scratchNum(key) = prepared.longs(key)(row)

    @tailrec
    private def mixParts(key: Int, acc: Int): Int =
      if key == width then acc
      else
        val piece =
          if !scratchPresent(key) then ColumnHash.mixLong(Long.MinValue)
          else ColumnHash.mixLong(scratchNum(key))
        mixParts(key + 1, ColumnHash.mixHash(acc ^ piece))

    @tailrec
    private def sameGroup(group: Int, key: Int): Boolean =
      if key == width then true
      else if presents(key)(group) != scratchPresent(key) then false
      else if !scratchPresent(key) then sameGroup(group, key + 1)
      else if numbers(key)(group) != scratchNum(key) then false
      else sameGroup(group, key + 1)

    @tailrec
    private def copyParts(group: Int, key: Int): Unit =
      if key < width then
        presents(key)(group) = scratchPresent(key)
        numbers(key)(group) = scratchNum(key)
        copyParts(group, key + 1)

    private def prepare(batch: ColumnBatch): Prepared =
      val words = new Array[Array[Long]](width)
      val ints = new Array[Array[Int]](width)
      val longs = new Array[Array[Long]](width)
      val dict = new Array[Texts](width)
      val codes = new Array[Array[Int]](width)
      val hashes = new Array[Array[Int]](width)
      fill(batch, words, ints, longs, dict, codes, hashes, 0)
      new Prepared(words, ints, longs, dict, codes, hashes)

    @tailrec
    private def fill(
        batch: ColumnBatch,
        words: Array[Array[Long]],
        ints: Array[Array[Int]],
        longs: Array[Array[Long]],
        dict: Array[Texts],
        codes: Array[Array[Int]],
        hashes: Array[Array[Int]],
        key: Int,
    ): Unit =
      if key < width then
        words(key) = WideGroup.columnAt(batch, ordinals(key)).validity.words
        if tags(key) == intTag then
          ints(key) = WideGroup.intColumn(batch, ordinals(key)).values
          longs(key) = emptyLongs
          dict(key) = emptyText
          codes(key) = emptyInts
        else if tags(key) == longTag then
          ints(key) = emptyInts
          longs(key) = WideGroup.longColumn(batch, ordinals(key)).values
          dict(key) = emptyText
          codes(key) = emptyInts
        else if tags(key) == decimalTag then
          ints(key) = emptyInts
          longs(key) = WideGroup.columnAt(batch, ordinals(key)) match
            case decimal: DecimalColumn => decimal.values
            case other =>
              throw new IllegalArgumentException(s"count key $key is $other, expected Decimal")
          dict(key) = emptyText
          codes(key) = emptyInts
        else
          val text = WideGroupText.textColumn(batch, ordinals(key))
          // The id of each code used so far, zero for the rest. Ids never change, so batches over
          // one dictionary share them.
          if !(lastDict(key) eq text.texts) then
            lastDict(key) = text.texts
            lastIds(key) = CountTexts.freshIds(text, texts(key), batch.length)
          ints(key) = lastIds(key)
          longs(key) = emptyLongs
          dict(key) = text.texts
          codes(key) = text.codes
          hashes(key) = text.hashesFor(batch.length)
        fill(batch, words, ints, longs, dict, codes, hashes, key + 1)

    @tailrec
    private def checkFields(out: Vector[ColumnField], key: Int): Unit =
      if key < width then
        val kind = out.lift(key).map(_.kind).getOrElse {
          throw new IllegalArgumentException(s"count output missing key $key")
        }
        val ok =
          if tags(key) == intTag then kind == ColumnKind.Int32
          else if tags(key) == longTag then kind == ColumnKind.Int64
          else if tags(key) == decimalTag then
            kind == ColumnKind.Decimal(precisions(key), scales(key))
          else kind == ColumnKind.Utf8
        require(ok, s"count output $kind does not match key $key")
        checkFields(out, key + 1)
      else
        val kind = out.lift(width).map(_.kind).getOrElse {
          throw new IllegalArgumentException("count output missing the count")
        }
        require(kind == ColumnKind.Int64, "count output is not a long")

    @tailrec
    private def writeKeys(columns: Array[Column], n: Int, key: Int): Unit =
      if key < width then
        val validity = Validity.pack(n, row => presents(key)(row))
        columns(key) = if tags(key) == intTag then
          val values = new Array[Int](n)
          copyInts(key, values, n, 0)
          Int32Column.of(values, validity, n)
        else if tags(key) == longTag then
          Int64Column.of(Arrays.copyOf(numbers(key), n), validity, n)
        else if tags(key) == decimalTag then
          DecimalColumn.of(
            precisions(key),
            scales(key),
            Arrays.copyOf(numbers(key), n),
            validity,
            n,
          )
        else
          val codes = new Array[Int](n)
          copyIds(key, codes, n, 0)
          texts(key).column(codes, validity, n).fitted(2 * n)
        writeKeys(columns, n, key + 1)

    @tailrec
    private def copyIds(key: Int, into: Array[Int], n: Int, row: Int): Unit =
      if row < n then
        if presents(key)(row) then into(row) = numbers(key)(row).toInt - 1
        copyIds(key, into, n, row + 1)

    @tailrec
    private def copyInts(key: Int, into: Array[Int], n: Int, row: Int): Unit =
      if row < n then
        into(row) = numbers(key)(row).toInt
        copyInts(key, into, n, row + 1)

    private final class Prepared(
        val words: Array[Array[Long]],
        val ints: Array[Array[Int]],
        val longs: Array[Array[Long]],
        val dict: Array[Texts],
        val codes: Array[Array[Int]],
        val hashes: Array[Array[Int]],
    )
