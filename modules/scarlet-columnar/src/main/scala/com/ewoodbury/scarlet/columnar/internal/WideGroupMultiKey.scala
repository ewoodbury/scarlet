package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DecimalRules, Measure}

import DistinctKernel.LongSet

/**
 * Distinct counts per group, kept apart from [[Measures]] which does not note distinct.
 *
 * Uses unboxed [[DistinctKernel.LongSet]] for integer, temporal, and floating-point distinct
 * columns, allocates only the typed array for each distinct column's actual kind, and grows in
 * lockstep with [[MultiKeys]] instead of pre-sizing to total input rows.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
private final class DistinctSets(
    measures: Vector[Measure],
    sources: Vector[Int],
    kinds: Vector[ColumnKind],
    initialCap: Int,
):
  private val distinct: Array[Int] = measures.zipWithIndex.collect {
    case (Measure.Distinct(at), _) => at
  }.toArray
  private val distinctKinds: Array[ColumnKind] = distinct.map { at =>
    kinds(sources.indexOf(at))
  }.toArray
  private val scales: Array[Int] = distinctKinds.map {
    case ColumnKind.Decimal(_, scale) => scale
    case _ => 0
  }.toArray
  private val longSets: Array[Array[LongSet]] = Array.tabulate(distinct.length) { i =>
    distinctKinds(i) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time | ColumnKind.Float64 | ColumnKind.Float32 =>
        new Array[LongSet](initialCap)
      case _ => Array.empty[LongSet]
  }
  private val stringSets: Array[Array[java.util.HashSet[String]]] =
    Array.tabulate(distinct.length) { i =>
      distinctKinds(i) match
        case ColumnKind.Utf8 => new Array[java.util.HashSet[String]](initialCap)
        case _ => Array.empty[java.util.HashSet[String]]
    }
  private val decimalSets: Array[Array[java.util.HashSet[(Long, Int)]]] =
    Array.tabulate(distinct.length) { i =>
      distinctKinds(i) match
        case ColumnKind.Decimal(_, _) => new Array[java.util.HashSet[(Long, Int)]](initialCap)
        case _ => Array.empty[java.util.HashSet[(Long, Int)]]
    }

  def grow(newCap: Int): Unit =
    var i = 0
    while i < distinct.length do
      if longSets(i).nonEmpty then longSets(i) = Arrays.copyOf(longSets(i), newCap)
      if stringSets(i).nonEmpty then stringSets(i) = Arrays.copyOf(stringSets(i), newCap)
      if decimalSets(i).nonEmpty then decimalSets(i) = Arrays.copyOf(decimalSets(i), newCap)
      i += 1

  def note(batch: ColumnBatch, slots: Array[Int]): Unit =
    noteFrom(0, batch, slots)

  @tailrec
  private def noteFrom(index: Int, batch: ColumnBatch, slots: Array[Int]): Unit =
    if index < distinct.length then
      noteOne(index, batch, slots)
      noteFrom(index + 1, batch, slots)

  private def noteOne(index: Int, batch: ColumnBatch, slots: Array[Int]): Unit =
    val ordinal = distinct(index)
    val rowCount = batch.length
    distinctKinds(index) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time =>
        val sets = longSets(index)
        if isLongKind(distinctKinds(index)) then
          val column = WideGroup.longColumn(batch, ordinal)
          val vals = column.values
          val words = column.validity.words
          var row = 0
          while row < rowCount do
            if Validity.isSet(words, row) then
              val group = slots(row)
              var set = sets(group)
              if set == null then
                set = new LongSet(4)
                sets(group) = set
              val _ = set.add(vals(row))
            row += 1
        else
          val column = WideGroup.intColumn(batch, ordinal)
          val vals = column.values
          val words = column.validity.words
          var row = 0
          while row < rowCount do
            if Validity.isSet(words, row) then
              val group = slots(row)
              var set = sets(group)
              if set == null then
                set = new LongSet(4)
                sets(group) = set
              val _ = set.add(vals(row).toLong)
            row += 1
      case ColumnKind.Float64 =>
        val sets = longSets(index)
        val column = WideGroup.doubleColumn(batch, ordinal)
        val vals = column.values
        val words = column.validity.words
        var row = 0
        while row < rowCount do
          if Validity.isSet(words, row) then
            val group = slots(row)
            var set = sets(group)
            if set == null then
              set = new LongSet(4)
              sets(group) = set
            val v = vals(row)
            val bits = java.lang.Double.doubleToLongBits(if v == 0.0 then 0.0 else v)
            val _ = set.add(bits)
          row += 1
      case ColumnKind.Float32 =>
        val sets = longSets(index)
        val column = WideGroup.floatColumn(batch, ordinal)
        val vals = column.values
        val words = column.validity.words
        var row = 0
        while row < rowCount do
          if Validity.isSet(words, row) then
            val group = slots(row)
            var set = sets(group)
            if set == null then
              set = new LongSet(4)
              sets(group) = set
            val v = vals(row).toDouble
            val bits = java.lang.Double.doubleToLongBits(if v == 0.0 then 0.0 else v)
            val _ = set.add(bits)
          row += 1
      case ColumnKind.Utf8 =>
        val sets = stringSets(index)
        val column = WideGroupText.textColumn(batch, ordinal)
        val dict = column.dictionary
        val codes = column.codes
        val words = column.validity.words
        var row = 0
        while row < rowCount do
          if Validity.isSet(words, row) then
            val group = slots(row)
            var set = sets(group)
            if set == null then
              set = new java.util.HashSet[String]()
              sets(group) = set
            val _ = set.add(dict(codes(row)))
          row += 1
      case ColumnKind.Decimal(_, _) =>
        val sets = decimalSets(index)
        val column = WideGroup.columnAt(batch, ordinal) match
          case decimal: DecimalColumn => decimal
          case other =>
            throw new IllegalArgumentException(
              s"distinct source $ordinal is $other, expected Decimal",
            )
        val vals = column.values
        val words = column.validity.words
        val scale = scales(index)
        var row = 0
        while row < rowCount do
          if Validity.isSet(words, row) then
            val group = slots(row)
            var set = sets(group)
            if set == null then
              set = new java.util.HashSet[(Long, Int)]()
              sets(group) = set
            val _ = set.add(DecimalRules.canonical(vals(row), scale))
          row += 1
      case other =>
        throw new IllegalArgumentException(s"distinct of $other is not supported")

  private def isLongKind(kind: ColumnKind): Boolean =
    kind match
      case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time => true
      case _ => false

  def counts(index: Int, n: Int): Array[Long] =
    val out = new Array[Long](n)
    countFrom(index, n, 0, out)
    out

  @tailrec
  private def countFrom(index: Int, n: Int, group: Int, out: Array[Long]): Unit =
    if group < n then
      out(group) = distinctKinds(index) match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
            ColumnKind.Time | ColumnKind.Float64 | ColumnKind.Float32 =>
          val set = longSets(index)(group)
          if set == null then 0L else set.count
        case ColumnKind.Utf8 =>
          val set = stringSets(index)(group)
          if set == null then 0L else set.size.toLong
        case ColumnKind.Decimal(_, _) =>
          val set = decimalSets(index)(group)
          if set == null then 0L else set.size.toLong
        case other => throw new IllegalArgumentException(s"distinct of $other is not supported")
      countFrom(index, n, group + 1, out)

/**
 * Growable multi-column hash table for [[WideGroupList.runMulti]].
 *
 * Starts small (at most 1024 entries) and grows dynamically so low- and medium-cardinality
 * multi-key groups stay in L2/L3 cache instead of allocating arrays sized to total input rows.
 * Pre-hashes UTF-8 dictionaries once per batch instead of recomputing String.hashCode per row.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
private final class MultiKeys(
    rows: Int,
    ordinals: Array[Int],
    tags: Array[Int],
    kinds: Array[ColumnKind],
    initialKeyCap: Int,
    onKeyGrow: (Int, Int) => Unit,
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
  val width: Int = ordinals.length
  private var keyCap = math.max(16, initialKeyCap)
  private var cap = ColumnHash.tableSize(math.min(math.max(rows, 1), keyCap))
  private var mask = cap - 1
  private var limit = cap * 7 / 10
  private var slots = new Array[Int](cap)
  private var used = 0
  private val numbers = Array.tabulate(width) { key =>
    if tags(key) == textTag then new Array[Long](0) else new Array[Long](keyCap)
  }
  private val texts = Array.tabulate(width) { key =>
    if tags(key) == textTag then new Array[String](keyCap) else new Array[String](0)
  }
  private val textHashes = Array.tabulate(width) { key =>
    if tags(key) == textTag then new Array[Int](keyCap) else new Array[Int](0)
  }
  private val presents = Array.fill(width)(new Array[Boolean](keyCap))
  private val scratchNum = new Array[Long](width)
  private val scratchText = new Array[String](width)
  private val scratchTextHash = new Array[Int](width)
  private val scratchPresent = new Array[Boolean](width)
  private val emptyInts = new Array[Int](0)
  private val emptyLongs = new Array[Long](0)
  private val emptyText = new Array[String](0)

  def usedCount: Int = used

  def absorb(batch: ColumnBatch): Array[Int] =
    val prepared = prepare(batch)
    val out = new Array[Int](batch.length)
    note(prepared, batch.length, 0, out)
    out

  @tailrec
  private def note(prepared: Prepared, live: Int, row: Int, out: Array[Int]): Unit =
    if row < live then
      if load(prepared, row, 0) then out(row) = place()
      note(prepared, live, row + 1, out)

  private def place(): Int =
    val index = probe(mixParts(0, 0) & mask)
    val occupied = slots(index)
    if occupied == 0 then insert(index)
    else occupied - 1

  @tailrec
  private def probe(index: Int): Int =
    val occupied = slots(index)
    if occupied == 0 || sameGroup(occupied - 1, 0) then index
    else probe((index + 1) & mask)

  private def insert(index: Int): Int =
    val group = used
    if group == keyCap then growKeys()
    copyParts(group, 0)
    used = group + 1
    slots(index) = group + 1
    if used >= limit then rehashSlots()
    group

  private def growKeys(): Unit =
    val oldCap = keyCap
    val nextCap = math.max(oldCap * 2, 16)
    var k = 0
    while k < width do
      if tags(k) == textTag then
        texts(k) = Arrays.copyOf(texts(k), nextCap)
        textHashes(k) = Arrays.copyOf(textHashes(k), nextCap)
      else numbers(k) = Arrays.copyOf(numbers(k), nextCap)
      presents(k) = Arrays.copyOf(presents(k), nextCap)
      k += 1
    keyCap = nextCap
    onKeyGrow(oldCap, nextCap)

  private def rehashSlots(): Unit =
    val nextCap = cap * 2
    val nextMask = nextCap - 1
    val nextSlots = new Array[Int](nextCap)
    var g = 0
    while g < used do
      var acc = 0
      var k = 0
      while k < width do
        val piece =
          if !presents(k)(g) then ColumnHash.mixLong(Long.MinValue)
          else if tags(k) == textTag then textHashes(k)(g)
          else ColumnHash.mixLong(numbers(k)(g))
        acc = ColumnHash.mixHash(acc ^ piece)
        k += 1
      var at = acc & nextMask
      while nextSlots(at) != 0 do at = (at + 1) & nextMask
      nextSlots(at) = g + 1
      g += 1
    cap = nextCap
    mask = nextMask
    limit = nextCap * 7 / 10
    slots = nextSlots

  @tailrec
  private def load(prepared: Prepared, row: Int, key: Int): Boolean =
    if key == width then true
    else
      val present = Validity.isSet(prepared.words(key), row)
      scratchPresent(key) = present
      if present then remember(prepared, row, key)
      else if tags(key) == textTag then
        scratchText(key) = ""
        scratchTextHash(key) = 0
      else scratchNum(key) = 0L
      load(prepared, row, key + 1)

  private def remember(prepared: Prepared, row: Int, key: Int): Unit =
    if tags(key) == textTag then
      val code = prepared.codes(key)(row)
      scratchText(key) = prepared.dict(key)(code)
      scratchTextHash(key) = prepared.dictHashes(key)(code)
    else if tags(key) == intTag then scratchNum(key) = prepared.ints(key)(row).toLong
    else scratchNum(key) = prepared.longs(key)(row)

  @tailrec
  private def mixParts(key: Int, acc: Int): Int =
    if key == width then acc
    else
      val piece =
        if !scratchPresent(key) then ColumnHash.mixLong(Long.MinValue)
        else if tags(key) == textTag then scratchTextHash(key)
        else ColumnHash.mixLong(scratchNum(key))
      mixParts(key + 1, ColumnHash.mixHash(acc ^ piece))

  @tailrec
  private def sameGroup(group: Int, key: Int): Boolean =
    if key == width then true
    else if presents(key)(group) != scratchPresent(key) then false
    else if !scratchPresent(key) then sameGroup(group, key + 1)
    else if tags(key) == textTag &&
      (textHashes(key)(group) != scratchTextHash(key) || texts(key)(group) != scratchText(key))
    then false
    else if tags(key) != textTag && numbers(key)(group) != scratchNum(key) then false
    else sameGroup(group, key + 1)

  @tailrec
  private def copyParts(group: Int, key: Int): Unit =
    if key < width then
      presents(key)(group) = scratchPresent(key)
      if tags(key) == textTag then
        texts(key)(group) = scratchText(key)
        textHashes(key)(group) = scratchTextHash(key)
      else numbers(key)(group) = scratchNum(key)
      copyParts(group, key + 1)

  private def prepare(batch: ColumnBatch): Prepared =
    val words = new Array[Array[Long]](width)
    val ints = new Array[Array[Int]](width)
    val longs = new Array[Array[Long]](width)
    val dict = new Array[Array[String]](width)
    val dictHashes = new Array[Array[Int]](width)
    val codes = new Array[Array[Int]](width)
    fill(batch, words, ints, longs, dict, dictHashes, codes, 0)
    new Prepared(words, ints, longs, dict, dictHashes, codes)

  @tailrec
  private def fill(
      batch: ColumnBatch,
      words: Array[Array[Long]],
      ints: Array[Array[Int]],
      longs: Array[Array[Long]],
      dict: Array[Array[String]],
      dictHashes: Array[Array[Int]],
      codes: Array[Array[Int]],
      key: Int,
  ): Unit =
    if key < width then
      words(key) = WideGroup.columnAt(batch, ordinals(key)).validity.words
      if tags(key) == intTag then
        ints(key) = WideGroup.intColumn(batch, ordinals(key)).values
        longs(key) = emptyLongs
        dict(key) = emptyText
        dictHashes(key) = emptyInts
        codes(key) = emptyInts
      else if tags(key) == longTag then
        ints(key) = emptyInts
        longs(key) = WideGroup.longColumn(batch, ordinals(key)).values
        dict(key) = emptyText
        dictHashes(key) = emptyInts
        codes(key) = emptyInts
      else if tags(key) == decimalTag then
        ints(key) = emptyInts
        longs(key) = WideGroup.columnAt(batch, ordinals(key)) match
          case decimal: DecimalColumn => decimal.values
          case other =>
            throw new IllegalArgumentException(s"multi key $key is $other, expected Decimal")
        dict(key) = emptyText
        dictHashes(key) = emptyInts
        codes(key) = emptyInts
      else
        val text = WideGroupText.textColumn(batch, ordinals(key))
        ints(key) = emptyInts
        longs(key) = emptyLongs
        val d = text.dictionary
        val hashes = new Array[Int](d.length)
        var i = 0
        while i < d.length do
          hashes(i) = d(i).hashCode
          i += 1
        dict(key) = d
        dictHashes(key) = hashes
        codes(key) = text.codes
      fill(batch, words, ints, longs, dict, dictHashes, codes, key + 1)

  @tailrec
  def writeKeys(columns: Array[Column], n: Int, key: Int): Unit =
    if key < width then
      val validity = Validity.pack(n, row => presents(key)(row))
      columns(key) = if tags(key) == intTag then
        val values = new Array[Int](n)
        copyInts(key, values, n, 0)
        if kinds(key) == ColumnKind.Date then DateColumn.of(values, validity, n)
        else Int32Column.of(values, validity, n)
      else if tags(key) == longTag then
        val values = Arrays.copyOf(numbers(key), n)
        if kinds(key) == ColumnKind.Timestamp then TimestampColumn.of(values, validity, n)
        else if kinds(key) == ColumnKind.Time then TimeColumn.of(values, validity, n)
        else Int64Column.of(values, validity, n)
      else if tags(key) == decimalTag then
        DecimalColumn.of(
          precisions(key),
          scales(key),
          Arrays.copyOf(numbers(key), n),
          validity,
          n,
        )
      else
        val out = new Array[String](n)
        copyTexts(key, out, n, 0)
        DictUtf8Column.fromIterable(out)
      writeKeys(columns, n, key + 1)

  @tailrec
  private def copyTexts(key: Int, into: Array[String], n: Int, row: Int): Unit =
    if row < n then
      if presents(key)(row) then into(row) = texts(key)(row)
      copyTexts(key, into, n, row + 1)

  @tailrec
  private def copyInts(key: Int, into: Array[Int], n: Int, row: Int): Unit =
    if row < n then
      into(row) = numbers(key)(row).toInt
      copyInts(key, into, n, row + 1)

  private final class Prepared(
      val words: Array[Array[Long]],
      val ints: Array[Array[Int]],
      val longs: Array[Array[Long]],
      val dict: Array[Array[String]],
      val dictHashes: Array[Array[Int]],
      val codes: Array[Array[Int]],
  )
