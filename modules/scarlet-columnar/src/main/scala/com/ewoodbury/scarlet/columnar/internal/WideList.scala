package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Builds list columns for `ListLit` and `ListBuild`.
 *
 * A literal is encoded once as a one-row nested column and then gathered to the batch length, so
 * every row shares one cached value and no `Cell` is built per row. A build uses fixed arity: row
 * `r` has `n` elements, so the child column is the row-major interleave of the element columns.
 * Concatenating the element columns and gathering them by the transpose index gives all element
 * kinds, nested ones included, without boxing.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideList:

  def literal(kind: ColumnKind.List, values: Vector[Cell], length: Int): Column =
    if length == 0 then NestedColumn.absent(kind, Validity.allValid(0), 0)
    else
      val input = WideInput.ofCells(ColumnField("list", kind), Vector(Cell.List(values)))
      val encoded = WideBatch.encode(WideColumns(Vector(input)))
      val one = encoded.columns.headOption match
        case Some(nested: NestedColumn) => nested
        case Some(other) =>
          throw new IllegalStateException(s"a list literal built ${other.logicalType}")
        case None => throw new IllegalStateException("a list literal built no column")
      if length == 1 then one
      else NestedColumn.gather(one, Array.fill(length)(0), length, length)

  def build(kind: ColumnKind.List, elements: Vector[Column], length: Int): Column =
    val arity = elements.size
    val total = Math.multiplyExact(length, arity)
    val offsets = new Array[Int](length + 1)
    var row = 0
    while row < length do
      offsets(row + 1) = Math.multiplyExact(row + 1, arity)
      row += 1
    val child =
      if total == 0 then AbsentColumns.atLeast(0).ofKind(kind.element, 0)
      else
        val stacked = ColumnBatches.childConcat(elements, total)
        val index = new Array[Int](total)
        var slot = 0
        row = 0
        while row < length do
          var element = 0
          while element < arity do
            index(slot) = element * length + row
            slot += 1
            element += 1
          row += 1
        ColumnGather.gather(stacked, index, total, total)
    NestedColumn.repeated(kind, offsets, Vector(child), Validity.allValid(length), length)
