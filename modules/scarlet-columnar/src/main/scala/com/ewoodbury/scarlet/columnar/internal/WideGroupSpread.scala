package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Grouped `stddev` and `variance` in first-seen order without cell vectors or HashMaps.
 *
 * One key column is hashed into dense group ids, and each distinct measure source keeps three
 * primitive arrays: the count, the running mean and the sum of squared differences (Welford).
 * `merge` is the parallel two-part formula used by `SpreadState`. A null key is its own group; a
 * null measure is skipped, and a group with fewer values than the sample needs emits null. Decimal
 * values are read from their unscaled long and scale, without BigDecimal.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[scarlet] object WideGroupSpread:

  private final class LongGroups:
    private var cap = 16
    private var used = new Array[Boolean](cap)
    private var keys = new Array[Long](cap)
    private var ids = new Array[Int](cap)
    private var size = 0
    private var values = new Array[Long](16)
    private var present = new Array[Boolean](16)
    private var nullGroup = -1

    def count: Int = size

    def value(group: Int): Long = values(group)

    def isPresent(group: Int): Boolean = present(group)

    def group(key: Long): Int =
      if size * 2 >= cap then grow()
      var index = ColumnHash.mixLong(key) & (cap - 1)
      while used(index) && keys(index) != key do index = (index + 1) & (cap - 1)
      if !used(index) then
        used(index) = true
        keys(index) = key
        ids(index) = size
        val group = size
        if group == values.length then growGroups()
        values(group) = key
        present(group) = true
        size += 1
        group
      else ids(index)

    def nullGroupId(): Int =
      if nullGroup < 0 then
        nullGroup = size
        if size == values.length then growGroups()
        values(size) = 0L
        present(size) = false
        size += 1
      nullGroup

    private def grow(): Unit =
      val oldUsed = used
      val oldKeys = keys
      val oldIds = ids
      cap = cap << 1
      used = new Array[Boolean](cap)
      keys = new Array[Long](cap)
      ids = new Array[Int](cap)
      var at = 0
      while at < oldUsed.length do
        if oldUsed(at) then
          val key = oldKeys(at)
          var slot = ColumnHash.mixLong(key) & (cap - 1)
          while used(slot) do slot = (slot + 1) & (cap - 1)
          used(slot) = true
          keys(slot) = key
          ids(slot) = oldIds(at)
        at += 1

    private def growGroups(): Unit =
      values = Arrays.copyOf(values, values.length * 2)
      present = Arrays.copyOf(present, present.length * 2)

  private final class TextGroups:
    private var cap = 16
    private var used = new Array[Boolean](cap)
    private var hashes = new Array[Int](cap)
    private var keys = new Array[String](cap)
    private var ids = new Array[Int](cap)
    private var size = 0
    private var values = new Array[String](16)
    private var present = new Array[Boolean](16)
    private var nullGroup = -1

    def count: Int = size

    def value(group: Int): String = values(group)

    def isPresent(group: Int): Boolean = present(group)

    def group(key: String): Int =
      if size * 2 >= cap then grow()
      val hash = key.hashCode
      var index = ColumnHash.mixHash(hash) & (cap - 1)
      while used(index) && !(hashes(index) == hash && keys(index) == key) do
        index = (index + 1) & (cap - 1)
      if !used(index) then
        used(index) = true
        hashes(index) = hash
        keys(index) = key
        ids(index) = size
        val group = size
        if group == values.length then growGroups()
        values(group) = key
        present(group) = true
        size += 1
        group
      else ids(index)

    def nullGroupId(): Int =
      if nullGroup < 0 then
        nullGroup = size
        if size == values.length then growGroups()
        values(size) = ""
        present(size) = false
        size += 1
      nullGroup

    private def grow(): Unit =
      val oldUsed = used
      val oldHashes = hashes
      val oldKeys = keys
      val oldIds = ids
      cap = cap << 1
      used = new Array[Boolean](cap)
      hashes = new Array[Int](cap)
      keys = new Array[String](cap)
      ids = new Array[Int](cap)
      var at = 0
      while at < oldUsed.length do
        if oldUsed(at) then
          val hash = oldHashes(at)
          val key = oldKeys(at)
          var slot = ColumnHash.mixHash(hash) & (cap - 1)
          while used(slot) do slot = (slot + 1) & (cap - 1)
          used(slot) = true
          hashes(slot) = hash
          keys(slot) = key
          ids(slot) = oldIds(at)
        at += 1

    private def growGroups(): Unit =
      values = Arrays.copyOf(values, values.length * 2)
      present = Arrays.copyOf(present, present.length * 2)

  private[columnar] final class Welford(groups: Int, sources: Int):
    var counts: Array[Array[Long]] = Array.fill(sources)(new Array[Long](math.max(groups, 1)))
    var means: Array[Array[Double]] = Array.fill(sources)(new Array[Double](math.max(groups, 1)))
    var m2s: Array[Array[Double]] = Array.fill(sources)(new Array[Double](math.max(groups, 1)))
    var rowCounts = new Array[Long](math.max(groups, 1))

    def ensure(groups: Int): Unit =
      if groups > rowCounts.length then
        val cap = math.max(groups, rowCounts.length * 2)
        counts = counts.map(Arrays.copyOf(_, cap))
        means = means.map(Arrays.copyOf(_, cap))
        m2s = m2s.map(Arrays.copyOf(_, cap))
        rowCounts = Arrays.copyOf(rowCounts, cap)

    def addRow(group: Int): Unit = rowCounts(group) += 1L

    def addRows(group: Int, rows: Long): Unit = rowCounts(group) += rows

    def add(source: Int, group: Int, value: Double): Unit =
      val count = counts(source)
      val mean = means(source)
      val m2 = m2s(source)
      val next = count(group) + 1L
      val old = mean(group)
      if count(group) == 0L then
        mean(group) = value
        m2(group) = 0.0
      else
        val delta = value - old
        val updated = old + delta / next.toDouble
        mean(group) = updated
        m2(group) = m2(group) + delta * (value - updated)
      count(group) = next

    def merge(
        source: Int,
        group: Int,
        otherCount: Long,
        otherMean: Double,
        otherM2: Double,
    ): Unit =
      val merged = SpreadState(counts(source)(group), means(source)(group), m2s(source)(group))
        .merge(SpreadState(otherCount, otherMean, otherM2))
      counts(source)(group) = merged.count
      means(source)(group) = merged.mean
      m2s(source)(group) = merged.m2

    def column(source: Int, groups: Int, sample: Boolean, root: Boolean): Column =
      val values = new Array[Double](groups)
      val present = new Array[Boolean](groups)
      val counts = this.counts(source)
      val base = this.m2s(source)
      var group = 0
      while group < groups do
        val count = counts(group)
        if count >= (if sample then 2L else 1L) then
          present(group) = true
          val variance = base(group) / (if sample then (count - 1).toDouble else count.toDouble)
          val result = if root then math.sqrt(variance) else variance
          values(group) = if result == 0.0 then 0.0 else result
        group += 1
      Float64Column.of(values, Validity.packed(present), groups)

  def run(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      out: Vector[ColumnField],
  ): Option[(Vector[ColumnField], ColumnBatch)] =
    val rows = batches.foldLeft(0) { (total, batch) =>
      val next = total + batch.length
      require(next >= total, s"group input rows overflowed at $total + ${batch.length}")
      next
    }
    val wideDecimal =
      measures.exists { measure =>
        batches.exists { batch =>
          WideGroup.columnAt(batch, measure.source) match
            case decimal: DecimalColumn => decimal.isWide
            case _ => false
        }
      } || keys.headOption.exists { key =>
        batches.headOption.exists { batch =>
          WideGroup.columnAt(batch, key) match
            case decimal: DecimalColumn => decimal.isWide
            case _ => false
        }
      }
    if rows == 0 || keys.size > 1 || measures.isEmpty || wideDecimal ||
      !measures.forall(isSpread) || measures.exists(measure => !supportedMeasure(fields, measure))
    then None
    else if keys.isEmpty then Some(global(batches, measures, out, rows))
    else
      keys.headOption.flatMap { key =>
        fields.lift(key).map(_.kind) match
          case Some(ColumnKind.Int32) =>
            Some(keyed(batches, key, measures, out, new LongGroups, keyKind = 0))
          case Some(ColumnKind.Int64) =>
            Some(keyed(batches, key, measures, out, new LongGroups, keyKind = 1))
          case Some(ColumnKind.Date) =>
            Some(keyed(batches, key, measures, out, new LongGroups, keyKind = 2))
          case Some(ColumnKind.Timestamp) =>
            Some(keyed(batches, key, measures, out, new LongGroups, keyKind = 3))
          case Some(ColumnKind.Time) =>
            Some(keyed(batches, key, measures, out, new LongGroups, keyKind = 4))
          case Some(ColumnKind.Utf8) =>
            Some(keyedText(batches, key, measures, out))
          case Some(ColumnKind.Decimal(precision, scale)) =>
            Some(
              keyed(
                batches,
                key,
                measures,
                out,
                new LongGroups,
                keyKind = 5,
                precision = precision,
                scale = scale,
              ),
            )
          case _ => None
      }

  private def isSpread(measure: Measure): Boolean = measure match
    case Measure.StdDev(_, _) | Measure.Variance(_, _) => true
    case _ => false

  private[columnar] def supportedMeasure(fields: Vector[ColumnField], measure: Measure): Boolean =
    fields.lift(measure.source).exists { field =>
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
            ColumnKind.Decimal(_, _) =>
          true
        case _ => false
    }

  private def global(
      batches: Seq[ColumnBatch],
      measures: Vector[Measure],
      out: Vector[ColumnField],
      rows: Int,
  ): (Vector[ColumnField], ColumnBatch) =
    val sources = sourcesOf(measures)
    val states = new Welford(1, sources.length)
    states.addRows(0, rows.toLong)
    batches.foreach { batch =>
      sources.indices.foreach { source =>
        addColumn(batch, sources(source), 0, states, source)
      }
    }
    emit(out, None, 1, measures, sources, states)

  private def keyed(
      batches: Seq[ColumnBatch],
      key: Int,
      measures: Vector[Measure],
      out: Vector[ColumnField],
      table: LongGroups,
      keyKind: Int,
      precision: Int = 0,
      scale: Int = 0,
  ): (Vector[ColumnField], ColumnBatch) =
    val sources = sourcesOf(measures)
    val states = new Welford(16, sources.length)
    var groupCount = 0
    batches.foreach { batch =>
      val groupOf = new Array[Int](batch.length)
      val column = WideGroup.columnAt(batch, key)
      val words = column.validity.words
      var row = 0
      while row < batch.length do
        groupOf(row) = if Validity.isSet(words, row) then
          val value = keyKind match
            case 0 | 2 => WideGroup.intColumn(batch, key).values(row).toLong
            case 1 | 3 | 4 => WideGroup.longColumn(batch, key).values(row)
            case 5 =>
              column match
                case decimal: DecimalColumn => decimal.values(row)
                case other => throw new IllegalArgumentException(s"spread key $key is $other")
            case _ => 0L
          table.group(value)
        else table.nullGroupId()
        row += 1
      groupCount = table.count
      states.ensure(groupCount)
      var counted = 0
      while counted < batch.length do
        states.addRow(groupOf(counted))
        counted += 1
      sources.indices.foreach { source =>
        addColumnByGroup(batch, sources(source), groupOf, states, source)
      }
    }
    val keyColumn = keyColumnOf(table, keyKind, precision, scale)
    emit(out, Some(keyColumn), groupCount, measures, sources, states)

  private def keyedText(
      batches: Seq[ColumnBatch],
      key: Int,
      measures: Vector[Measure],
      out: Vector[ColumnField],
  ): (Vector[ColumnField], ColumnBatch) =
    val sources = sourcesOf(measures)
    val states = new Welford(16, sources.length)
    val table = new TextGroups
    var groupCount = 0
    var last = Texts.empty
    var mapped = Array.emptyIntArray
    batches.foreach { batch =>
      val column = WideGroupText.textColumn(batch, key)
      val dictionary = column.texts
      val codes = column.codes
      val words = column.validity.words
      if !(last eq dictionary) then
        last = dictionary
        mapped = new Array[Int](dictionary.length)
        Arrays.fill(mapped, -1)
      val groupOf = new Array[Int](batch.length)
      var row = 0
      while row < batch.length do
        groupOf(row) = if Validity.isSet(words, row) then
          val code = codes(row)
          val cached = mapped(code)
          if cached >= 0 then cached
          else
            val group = table.group(dictionary(code))
            mapped(code) = group
            group
        else table.nullGroupId()
        row += 1
      groupCount = table.count
      states.ensure(groupCount)
      var counted = 0
      while counted < batch.length do
        states.addRow(groupOf(counted))
        counted += 1
      sources.indices.foreach { source =>
        addColumnByGroup(batch, sources(source), groupOf, states, source)
      }
    }
    val texts = new Array[String](groupCount)
    var group = 0
    while group < groupCount do
      if table.isPresent(group) then texts(group) = table.value(group)
      group += 1
    val keyColumn = DictUtf8Column.fromIterable(texts)
    emit(out, Some(keyColumn), groupCount, measures, sources, states)

  private def keyColumnOf(
      table: LongGroups,
      keyKind: Int,
      precision: Int,
      scale: Int,
  ): Column =
    val count = table.count
    val present = new Array[Boolean](count)
    var group = 0
    while group < count do
      present(group) = table.isPresent(group)
      group += 1
    val validity = Validity.packed(present)
    keyKind match
      case 0 | 2 =>
        val values = new Array[Int](count)
        var at = 0
        while at < count do
          values(at) = table.value(at).toInt
          at += 1
        if keyKind == 0 then Int32Column.of(values, validity, count)
        else DateColumn.of(values, validity, count)
      case 1 | 3 | 4 =>
        val values = new Array[Long](count)
        var at = 0
        while at < count do
          values(at) = table.value(at)
          at += 1
        if keyKind == 1 then Int64Column.of(values, validity, count)
        else if keyKind == 3 then TimestampColumn.of(values, validity, count)
        else TimeColumn.of(values, validity, count)
      case 5 =>
        val values = new Array[Long](count)
        var at = 0
        while at < count do
          values(at) = table.value(at)
          at += 1
        DecimalColumn.of(precision, scale, values, validity, count)
      case _ => throw new IllegalArgumentException(s"spread key kind $keyKind")

  private def sourcesOf(measures: Vector[Measure]): Array[Int] =
    measures.map(_.source).distinct.toArray

  private[columnar] def addColumn(
      batch: ColumnBatch,
      ordinal: Int,
      group: Int,
      states: Welford,
      state: Int,
  ): Unit =
    val column = WideGroup.columnAt(batch, ordinal)
    val words = column.validity.words
    val rows = batch.length
    var row = 0
    column match
      case ints: Int32Column =>
        while row < rows do
          if Validity.isSet(words, row) then states.add(state, group, ints.values(row).toDouble)
          row += 1
      case longs: Int64Column =>
        while row < rows do
          if Validity.isSet(words, row) then states.add(state, group, longs.values(row).toDouble)
          row += 1
      case reals: Float64Column =>
        while row < rows do
          if Validity.isSet(words, row) then states.add(state, group, reals.values(row))
          row += 1
      case floats: Float32Column =>
        while row < rows do
          if Validity.isSet(words, row) then states.add(state, group, floats.values(row).toDouble)
          row += 1
      case decimals: DecimalColumn =>
        val divisor = math.pow(10.0, decimals.scale.toDouble)
        while row < rows do
          if Validity.isSet(words, row) then
            states.add(state, group, decimals.values(row).toDouble / divisor)
          row += 1
      case other => throw new IllegalArgumentException(s"spread source $ordinal is $other")

  private[columnar] def addColumnByGroup(
      batch: ColumnBatch,
      ordinal: Int,
      groupOf: Array[Int],
      states: Welford,
      state: Int,
  ): Unit =
    val column = WideGroup.columnAt(batch, ordinal)
    val words = column.validity.words
    val rows = batch.length
    var row = 0
    column match
      case ints: Int32Column =>
        while row < rows do
          if Validity.isSet(words, row) then
            states.add(state, groupOf(row), ints.values(row).toDouble)
          row += 1
      case longs: Int64Column =>
        while row < rows do
          if Validity.isSet(words, row) then
            states.add(state, groupOf(row), longs.values(row).toDouble)
          row += 1
      case reals: Float64Column =>
        while row < rows do
          if Validity.isSet(words, row) then states.add(state, groupOf(row), reals.values(row))
          row += 1
      case floats: Float32Column =>
        while row < rows do
          if Validity.isSet(words, row) then
            states.add(state, groupOf(row), floats.values(row).toDouble)
          row += 1
      case decimals: DecimalColumn =>
        val divisor = math.pow(10.0, decimals.scale.toDouble)
        while row < rows do
          if Validity.isSet(words, row) then
            states.add(state, groupOf(row), decimals.values(row).toDouble / divisor)
          row += 1
      case other => throw new IllegalArgumentException(s"spread source $ordinal is $other")

  private def emit(
      out: Vector[ColumnField],
      key: Option[Column],
      groups: Int,
      measures: Vector[Measure],
      sources: Array[Int],
      states: Welford,
  ): (Vector[ColumnField], ColumnBatch) =
    val rowCount = Arrays.copyOf(states.rowCounts, groups)
    val built = Vector.newBuilder[Column]
    key.foreach(built += _)
    built += Int64Column.of(rowCount, Validity.allValid(groups), groups)
    measures.foreach { measure =>
      val source = sources.indexWhere(_ == measure.source)
      measure match
        case Measure.StdDev(_, sample) =>
          built += states.column(source, groups, sample, root = true)
        case Measure.Variance(_, sample) =>
          built += states.column(source, groups, sample, root = false)
        case _ => throw new IllegalArgumentException("not a spread measure")
    }
    val columns = built.result()
    (out, new ColumnBatch(columns.map(_.logicalType), columns, groups))
