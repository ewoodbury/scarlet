package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DecimalRules, Measure}

/** Distinct counts per group, kept apart from [[Measures]] which does not note distinct. */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
private final class DistinctSets(
    measures: Vector[Measure],
    sources: Vector[Int],
    kinds: Vector[ColumnKind],
    rows: Int,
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
  private val longSets = Array.tabulate(distinct.length) { _ =>
    new Array[java.util.HashSet[Long]](rows)
  }
  private val doubleSets = Array.tabulate(distinct.length) { _ =>
    new Array[java.util.HashSet[Double]](rows)
  }
  private val stringSets = Array.tabulate(distinct.length) { _ =>
    new Array[java.util.HashSet[String]](rows)
  }
  private val decimalSets = Array.tabulate(distinct.length) { _ =>
    new Array[java.util.HashSet[(Long, Int)]](rows)
  }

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
        if isLongKind(distinctKinds(index)) then
          val column = WideGroup.longColumn(batch, ordinal)
          var row = 0
          while row < rowCount do
            if Validity.isSet(column.validity.words, row) then
              val group = slots(row)
              if longSets(index)(group) == null then
                longSets(index)(group) = new java.util.HashSet[Long]()
              val _ = longSets(index)(group).add(column.values(row))
            row += 1
        else
          val column = WideGroup.intColumn(batch, ordinal)
          var row = 0
          while row < rowCount do
            if Validity.isSet(column.validity.words, row) then
              val group = slots(row)
              if longSets(index)(group) == null then
                longSets(index)(group) = new java.util.HashSet[Long]()
              val _ = longSets(index)(group).add(column.values(row).toLong)
            row += 1
      case ColumnKind.Float64 =>
        val column = WideGroup.doubleColumn(batch, ordinal)
        var row = 0
        while row < rowCount do
          if Validity.isSet(column.validity.words, row) then
            val group = slots(row)
            if doubleSets(index)(group) == null then
              doubleSets(index)(group) = new java.util.HashSet[Double]()
            val _ = doubleSets(index)(group).add(column.values(row))
          row += 1
      case ColumnKind.Float32 =>
        val column = WideGroup.floatColumn(batch, ordinal)
        var row = 0
        while row < rowCount do
          if Validity.isSet(column.validity.words, row) then
            val group = slots(row)
            if doubleSets(index)(group) == null then
              doubleSets(index)(group) = new java.util.HashSet[Double]()
            val _ = doubleSets(index)(group).add(column.values(row).toDouble)
          row += 1
      case ColumnKind.Utf8 =>
        val column = WideGroupText.textColumn(batch, ordinal)
        var row = 0
        while row < rowCount do
          if Validity.isSet(column.validity.words, row) then
            val group = slots(row)
            if stringSets(index)(group) == null then
              stringSets(index)(group) = new java.util.HashSet[String]()
            val _ = stringSets(index)(group).add(column.dictionary(column.codes(row)))
          row += 1
      case ColumnKind.Decimal(_, _) =>
        val column = WideGroup.columnAt(batch, ordinal) match
          case decimal: DecimalColumn => decimal
          case other =>
            throw new IllegalArgumentException(
              s"distinct source $ordinal is $other, expected Decimal",
            )
        var row = 0
        while row < rowCount do
          if Validity.isSet(column.validity.words, row) then
            val group = slots(row)
            if decimalSets(index)(group) == null then
              decimalSets(index)(group) = new java.util.HashSet[(Long, Int)]()
            val _ = decimalSets(index)(group).add(
              DecimalRules.canonical(column.values(row), scales(index)),
            )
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
            ColumnKind.Time =>
          if longSets(index)(group) == null then 0L else longSets(index)(group).size.toLong
        case ColumnKind.Float64 | ColumnKind.Float32 =>
          if doubleSets(index)(group) == null then 0L else doubleSets(index)(group).size.toLong
        case ColumnKind.Utf8 =>
          if stringSets(index)(group) == null then 0L else stringSets(index)(group).size.toLong
        case ColumnKind.Decimal(_, _) =>
          if decimalSets(index)(group) == null then 0L else decimalSets(index)(group).size.toLong
        case other => throw new IllegalArgumentException(s"distinct of $other is not supported")
      countFrom(index, n, group + 1, out)

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private final class MultiKeys(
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
  val width: Int = ordinals.length
  private val cap = ColumnHash.tableSize(rows)
  private val mask = cap - 1
  private val slots = new Array[Int](cap)
  private val used = new Array[Int](1)
  private val numbers = Array.tabulate(width) { key =>
    if tags(key) == textTag then new Array[Long](0) else new Array[Long](rows)
  }
  private val texts = Array.tabulate(width) { key =>
    if tags(key) == textTag then new Array[String](rows) else new Array[String](0)
  }
  private val presents = Array.fill(width)(new Array[Boolean](rows))
  private val scratchNum = new Array[Long](width)
  private val scratchText = new Array[String](width)
  private val scratchPresent = new Array[Boolean](width)
  private val emptyInts = new Array[Int](0)
  private val emptyLongs = new Array[Long](0)
  private val emptyText = new Array[String](0)

  def usedCount: Int = used(0)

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
    val group = used(0)
    copyParts(group, 0)
    used(0) = group + 1
    slots(index) = group + 1
    group

  @tailrec
  private def load(prepared: Prepared, row: Int, key: Int): Boolean =
    if key == width then true
    else
      val present = Validity.isSet(prepared.words(key), row)
      scratchPresent(key) = present
      if present then remember(prepared, row, key)
      else if tags(key) == textTag then scratchText(key) = ""
      else scratchNum(key) = 0L
      load(prepared, row, key + 1)

  private def remember(prepared: Prepared, row: Int, key: Int): Unit =
    if tags(key) == textTag then scratchText(key) = prepared.dict(key)(prepared.codes(key)(row))
    else if tags(key) == intTag then scratchNum(key) = prepared.ints(key)(row).toLong
    else scratchNum(key) = prepared.longs(key)(row)

  @tailrec
  private def mixParts(key: Int, acc: Int): Int =
    if key == width then acc
    else
      val piece =
        if !scratchPresent(key) then ColumnHash.mixLong(Long.MinValue)
        else if tags(key) == textTag then scratchText(key).hashCode
        else ColumnHash.mixLong(scratchNum(key))
      mixParts(key + 1, ColumnHash.mixHash(acc ^ piece))

  @tailrec
  private def sameGroup(group: Int, key: Int): Boolean =
    if key == width then true
    else if presents(key)(group) != scratchPresent(key) then false
    else if !scratchPresent(key) then sameGroup(group, key + 1)
    else if tags(key) == textTag && texts(key)(group) != scratchText(key) then false
    else if tags(key) != textTag && numbers(key)(group) != scratchNum(key) then false
    else sameGroup(group, key + 1)

  @tailrec
  private def copyParts(group: Int, key: Int): Unit =
    if key < width then
      presents(key)(group) = scratchPresent(key)
      if tags(key) == textTag then texts(key)(group) = scratchText(key)
      else numbers(key)(group) = scratchNum(key)
      copyParts(group, key + 1)

  private def prepare(batch: ColumnBatch): Prepared =
    val words = new Array[Array[Long]](width)
    val ints = new Array[Array[Int]](width)
    val longs = new Array[Array[Long]](width)
    val dict = new Array[Array[String]](width)
    val codes = new Array[Array[Int]](width)
    fill(batch, words, ints, longs, dict, codes, 0)
    new Prepared(words, ints, longs, dict, codes)

  @tailrec
  private def fill(
      batch: ColumnBatch,
      words: Array[Array[Long]],
      ints: Array[Array[Int]],
      longs: Array[Array[Long]],
      dict: Array[Array[String]],
      codes: Array[Array[Int]],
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
            throw new IllegalArgumentException(s"multi key $key is $other, expected Decimal")
        dict(key) = emptyText
        codes(key) = emptyInts
      else
        val text = WideGroupText.textColumn(batch, ordinals(key))
        ints(key) = emptyInts
        longs(key) = emptyLongs
        dict(key) = text.dictionary
        codes(key) = text.codes
      fill(batch, words, ints, longs, dict, codes, key + 1)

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
      val codes: Array[Array[Int]],
  )
