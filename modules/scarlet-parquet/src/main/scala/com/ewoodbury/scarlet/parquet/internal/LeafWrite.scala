package com.ewoodbury.scarlet.parquet.internal

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * One leaf of the schema that a file is written with, and how to find its values in a row.
 *
 * A struct is an optional group, a list is the three-level form of the Parquet specification with
 * the names `list` and `element`, and a map has `key_value`, `key` and `value`. Everything is
 * optional but the key of a map.
 */
private[parquet] final case class LeafWrite(
    column: Int,
    path: Vector[String],
    kind: ColumnKind,
    maxDefinition: Int,
    maxRepetition: Int,
    private val steps: List[LeafWrite.Step],
):

  /** The leaf as a column, for messages and for the encoders. */
  def field: ColumnField = ColumnField(path.mkString("."), kind)

  def flat: Boolean = steps.isEmpty

  /** The values of `rows`, with a null for every place without a value, and their levels. */
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  def shred(rows: Vector[Row]): LeafWrite.Shredded =
    val cells = ArrayBuffer.empty[Cell]
    val definitions = ArrayBuffer.empty[Int]
    val repetitions = ArrayBuffer.empty[Int]

    def emit(cell: Cell, repetition: Int, definition: Int): Unit =
      cells += cell
      definitions += definition
      repetitions += repetition

    def walk(cell: Cell, left: List[LeafWrite.Step], repetition: Int, definition: Int): Unit =
      left match
        case Nil =>
          if cell == Cell.Null then emit(cell, repetition, definition)
          else emit(cell, repetition, maxDefinition)
        case step :: rest =>
          val present = if step.required then definition else definition + 1
          (step, cell) match
            case (_, Cell.Null) => emit(Cell.Null, repetition, definition)
            case (LeafWrite.Step.Field(at, _), Cell.Struct(row)) =>
              walk(row.cells.lift(at).getOrElse(misfit(cell)), rest, repetition, present)
            case (LeafWrite.Step.Element(depth, _), Cell.List(values)) =>
              each(values, rest, repetition, present, depth)
            case (LeafWrite.Step.Entry(isKey, depth, _), Cell.Map(entries)) =>
              val side = entries.map((key, value) => if isKey then key else value)
              each(side, rest, repetition, present, depth)
            case _ => misfit(cell)

    def each(
        values: Vector[Cell],
        rest: List[LeafWrite.Step],
        repetition: Int,
        present: Int,
        depth: Int,
    ): Unit =
      if values.isEmpty then emit(Cell.Null, repetition, present)
      else
        values.iterator.zipWithIndex.foreach { (value, at) =>
          walk(value, rest, if at == 0 then repetition else depth, present + 1)
        }

    rows.foreach(row => walk(row.cells.lift(column).getOrElse(Cell.Null), steps, 0, 0))
    LeafWrite.Shredded(cells.toVector, definitions.toArray, repetitions.toArray)

  private def misfit(cell: Cell): Nothing =
    throw new IllegalArgumentException(s"column '${path.mkString(".")}' stores $cell")

private[parquet] object LeafWrite:

  final case class Shredded(cells: Vector[Cell], definitions: Array[Int], repetitions: Array[Int])

  /** One group between a column and its leaf. `depth` is the repetition level of a list. */
  enum Step:
    case Field(at: Int, inRequired: Boolean)
    case Element(depth: Int, inRequired: Boolean)
    case Entry(key: Boolean, depth: Int, inRequired: Boolean)

    /** Only the key of a map is required. */
    def required: Boolean = this match
      case Field(_, required) => required
      case Element(_, required) => required
      case Entry(_, _, required) => required

  /** The leaves of a schema in the order of the file. */
  def leavesOf(schema: Vector[ColumnField]): Vector[LeafWrite] =
    schema.zipWithIndex.flatMap { (field, column) =>
      below(column, field.kind, Vector(field.name), 0, 0, Nil, required = false)
    }

  private def below(
      column: Int,
      kind: ColumnKind,
      path: Vector[String],
      definition: Int,
      repetition: Int,
      steps: List[Step],
      required: Boolean,
  ): Vector[LeafWrite] =
    val present = if required then definition else definition + 1
    kind match
      case ColumnKind.Struct(fields) =>
        if fields.isEmpty then
          throw new IllegalArgumentException(
            s"column '${path.mkString(".")}' is a struct without fields, which Parquet cannot hold",
          )
        fields.zipWithIndex.flatMap { (field, at) =>
          below(
            column,
            field.kind,
            path :+ field.name,
            present,
            repetition,
            Step.Field(at, required) :: steps,
            required = false,
          )
        }
      case ColumnKind.List(element) =>
        below(
          column,
          element,
          path ++ Vector("list", "element"),
          present + 1,
          repetition + 1,
          Step.Element(repetition + 1, required) :: steps,
          required = false,
        )
      case ColumnKind.Map(key, value) =>
        def side(kind: ColumnKind, isKey: Boolean): Vector[LeafWrite] =
          below(
            column,
            kind,
            path ++ Vector("key_value", if isKey then "key" else "value"),
            present + 1,
            repetition + 1,
            Step.Entry(isKey, repetition + 1, required) :: steps,
            required = isKey,
          )
        side(key, isKey = true) ++ side(value, isKey = false)
      case leaf => Vector(LeafWrite(column, path, leaf, present, repetition, steps.reverse))

  /** Fails unless a nested cell has the shape of its kind. `leaf` checks a plain one. */
  def check(name: String, kind: ColumnKind, cell: Cell)(leaf: (ColumnField, Cell) => Unit): Unit =
    (kind, cell) match
      case (_: ColumnKind.Nested, Cell.Null) => ()
      case (ColumnKind.Struct(fields), Cell.Struct(row)) if row.cells.length == fields.length =>
        fields.zip(row.cells).foreach { (field, held) =>
          check(s"$name.${field.name}", field.kind, held)(leaf)
        }
      case (ColumnKind.List(element), Cell.List(values)) =>
        values.foreach(check(name, element, _)(leaf))
      case (ColumnKind.Map(key, value), Cell.Map(entries)) =>
        entries.foreach { (k, v) =>
          if k == Cell.Null then
            throw new IllegalArgumentException(s"$name has a map with a null key")
          check(name, key, k)(leaf)
          check(name, value, v)(leaf)
        }
      case (nested: ColumnKind.Nested, _) =>
        throw new IllegalArgumentException(s"$name stores $cell, expected ${nested.label}")
      case _ => leaf(ColumnField(name, kind), cell)
