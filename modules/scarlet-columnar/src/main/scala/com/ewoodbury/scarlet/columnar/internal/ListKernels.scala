package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * The list building functions: `list_concat` and `||`, `list_append` / `list_prepend`, `flatten`,
 * `list_resize`, `list_reverse`, and `repeat` for lists.
 *
 * Every kernel works on offsets and child columns in batch loops. The result child is built by
 * gathering from the input children (stacked with `childConcat` when two children meet), so no
 * `Cell` is built per row. A null list stays null; a null element stays a null element.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
private[scarlet] object ListKernels:

  def concat(
      kind: ColumnKind.List,
      inputs: Vector[Column],
      skipNull: Boolean,
      length: Int,
  ): Column =
    val children = inputs.map(input => nested(input).children(0))
    val stacked = ColumnBatches.childConcat(children, children.map(_.length).sum)
    var base = 0
    val bases = children.map(child => { val found = base; base += child.length; found })
    var index = Vector.empty[Int]
    val offsets = new Array[Int](length + 1)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      present(row) = if skipNull then true else inputs.forall(_.isValid(row))
      inputs.indices.foreach { at =>
        val source = nested(inputs(at))
        if source.isValid(row) then
          var slot = source.offsets(row)
          while slot < source.offsets(row + 1) do
            index = index :+ bases(at) + slot
            slot += 1
      }
      offsets(row + 1) = index.size
      row += 1
    build(kind, offsets, stacked, index, present, length)

  def append(
      kind: ColumnKind.List,
      list: Column,
      value: Column,
      front: Boolean,
      length: Int,
  ): Column =
    val source = nested(list)
    val child = source.children(0)
    val stacked = ColumnBatches.childConcat(Vector(child, value), child.length + value.length)
    var index = Vector.empty[Int]
    val offsets = new Array[Int](length + 1)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      // A null list is an empty list here: the value alone is the result.
      if source.isValid(row) then
        if front then index = index :+ child.length + row
        var slot = source.offsets(row)
        while slot < source.offsets(row + 1) do
          index = index :+ slot
          slot += 1
        if !front then index = index :+ child.length + row
      else index = index :+ child.length + row
      present(row) = true
      offsets(row + 1) = index.size
      row += 1
    build(kind, offsets, stacked, index, present, length)

  def flatten(kind: ColumnKind.List, input: Column, length: Int): Column =
    val source = nested(input)
    val inner = nested(source.children(0))
    val child = inner.children(0)
    var index = Vector.empty[Int]
    val offsets = new Array[Int](length + 1)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      present(row) = source.isValid(row)
      if present(row) then
        var slot = source.offsets(row)
        while slot < source.offsets(row + 1) do
          if inner.isValid(slot) then
            var place = inner.offsets(slot)
            while place < inner.offsets(slot + 1) do
              index = index :+ place
              place += 1
          slot += 1
      offsets(row + 1) = index.size
      row += 1
    build(kind, offsets, child, index, present, length)

  def resize(
      kind: ColumnKind.List,
      input: Column,
      count: Column,
      fill: Option[Column],
      length: Int,
  ): Column =
    val source = nested(input)
    val child = source.children(0)
    val fillSource: Column =
      fill match
        case Some(column) => column
        case None => AbsentColumns.atLeast(1).ofKind(kind.element, 1)
    val stacked =
      ColumnBatches.childConcat(Vector(child, fillSource), child.length + fillSource.length)
    var index = Vector.empty[Int]
    val offsets = new Array[Int](length + 1)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      present(row) = source.isValid(row)
      if present(row) && count.isValid(row) then
        val wanted = countValue(count, row)
        if wanted < 0 then throw ScarletFailure.user(s"list_resize size $wanted is negative")
        val from = source.offsets(row)
        val until = source.offsets(row + 1)
        val take = math.min(wanted, until - from)
        var slot = 0
        while slot < take do
          index = index :+ from + slot
          slot += 1
        while index.size - offsets(row) < wanted do
          index = index :+ (child.length + (if fill.isDefined then row else 0))
      // A null count gives an empty list, not a null one.
      offsets(row + 1) = index.size
      row += 1
    build(kind, offsets, stacked, index, present, length)

  def reverse(kind: ColumnKind.List, input: Column, length: Int): Column =
    val source = nested(input)
    val child = source.children(0)
    var index = Vector.empty[Int]
    val offsets = new Array[Int](length + 1)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      present(row) = source.isValid(row)
      if present(row) then
        var slot = source.offsets(row + 1) - 1
        while slot >= source.offsets(row) do
          index = index :+ slot
          slot -= 1
      offsets(row + 1) = index.size
      row += 1
    build(kind, offsets, child, index, present, length)

  def repeat(kind: ColumnKind.List, input: Column, count: Column, length: Int): Column =
    val source = nested(input)
    val child = source.children(0)
    var index = Vector.empty[Int]
    val offsets = new Array[Int](length + 1)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      present(row) = source.isValid(row) && count.isValid(row)
      if present(row) then
        val times = countValue(count, row)
        if times < 0 then throw ScarletFailure.user(s"repeat count $times is negative")
        var timesDone = 0
        while timesDone < times do
          var slot = source.offsets(row)
          while slot < source.offsets(row + 1) do
            index = index :+ slot
            slot += 1
          timesDone += 1
      offsets(row + 1) = index.size
      row += 1
    build(kind, offsets, child, index, present, length)

  private def countValue(count: Column, row: Int): Int = count match
    case ints: com.ewoodbury.scarlet.columnar.internal.Int32Column =>
      val value = ints.values(row).toLong
      if value > Int.MaxValue then throw ScarletFailure.user(s"list size $value is too large")
      else value.toInt
    case longs: Int64Column =>
      val value = longs.values(row)
      if value > Int.MaxValue then throw ScarletFailure.user(s"list size $value is too large")
      else value.toInt
    case other => throw new IllegalArgumentException(s"$other is not a count")

  private def nested(column: Column): NestedColumn = column match
    case held: NestedColumn => held
    case other => throw new IllegalArgumentException(s"$other is not a list")

  private def build(
      kind: ColumnKind.List,
      offsets: Array[Int],
      stacked: Column,
      index: Vector[Int],
      present: Array[Boolean],
      length: Int,
  ): Column =
    val child =
      if index.isEmpty then AbsentColumns.atLeast(0).ofKind(kind.element, 0)
      else ColumnBatches.gather(stacked, index.toArray, index.size, index.size)
    NestedColumn.repeated(kind, offsets, Vector(child), Validity.pack(length, present), length)
