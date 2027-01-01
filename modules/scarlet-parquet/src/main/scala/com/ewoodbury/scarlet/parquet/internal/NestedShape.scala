package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.internal.ColumnPart
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

import ParquetMeta.SchemaEle

/**
 * How a file stores a struct, list or map, or a value in one.
 *
 * A Parquet file has only the leaves. Beside each value of a leaf stand two numbers. The
 * definition level says how many of the optional and repeated groups around the value are there.
 * The repetition level says which of the lists around it goes on, and 0 starts a row.
 */
private[parquet] sealed trait NestedShape:
  def kind: ColumnKind

  /** The leaves, in the order of the file. */
  def leaves: Vector[NestedShape.Leaf]

  /**
   * The leaf that shows the nulls and sizes of the groups around it, or `None` when none is read.
   */
  final def shown: Option[Int] = Some(leaves.indexWhere(_.read)).filter(_ >= 0)

  /** This shape with only the leaves in `part` read. A group that is read keeps one leaf. */
  final def reading(part: ColumnPart): NestedShape =
    val chosen = this match
      case leaf: NestedShape.Leaf => leaf
      case struct: NestedShape.Struct =>
        struct.copy(children = NestedShape.some(struct.children, part))
      case list: NestedShape.Repeated =>
        list.copy(children = NestedShape.some(list.children, part))
    if part == ColumnPart.Whole then this
    else if chosen.shown.isDefined then chosen
    else chosen.only(NestedShape.cheapest(chosen.leaves))

  /** This shape with leaf `at` read and no other. */
  private def only(at: Int): NestedShape =
    def inside(children: Vector[NestedShape]): Vector[NestedShape] =
      children.zip(children.scanLeft(at)((left, child) => left - child.leaves.size)).map(_.only(_))
    this match
      case leaf: NestedShape.Leaf => leaf.copy(read = at == 0)
      case struct: NestedShape.Struct => struct.copy(children = inside(struct.children))
      case list: NestedShape.Repeated => list.copy(children = inside(list.children))

private[parquet] object NestedShape:

  /**
   * One leaf. A slot for it exists from definition level `exists`, and it has a value at
   * `definition`. `repetition` is the number of lists around it.
   */
  final case class Leaf(
      schema: LeafSchema,
      exists: Int,
      definition: Int,
      repetition: Int,
      read: Boolean = true,
  ) extends NestedShape:
    def kind: ColumnKind = schema.kind
    def leaves: Vector[Leaf] = Vector(this)

  /** Present from definition level `definition`. */
  final case class Struct(
      kind: ColumnKind.Struct,
      definition: Int,
      children: Vector[NestedShape],
  ) extends NestedShape:
    val leaves: Vector[Leaf] = children.flatMap(_.leaves)

  /**
   * A list or map. It is present from definition level `definition`, and has an element from
   * `definition + 1`. Repetition level `repetition` goes on with it.
   */
  final case class Repeated(
      kind: ColumnKind.List | ColumnKind.Map,
      definition: Int,
      repetition: Int,
      children: Vector[NestedShape],
  ) extends NestedShape:
    val leaves: Vector[Leaf] = children.flatMap(_.leaves)

  private def some(children: Vector[NestedShape], part: ColumnPart): Vector[NestedShape] =
    part match
      case ColumnPart.Whole => children
      case ColumnPart.Children(byPlace) =>
        children.zipWithIndex.map { (child, place) =>
          byPlace.get(place).fold(child.only(-1))(child.reading)
        }

  /**
   * The place of the leaf with the fewest entries, and among those one that is quick to decode.
   */
  private def cheapest(leaves: Vector[Leaf]): Int =
    def cost(leaf: Leaf): (Int, Int) =
      val slow = leaf.schema.kind match
        case ColumnKind.Utf8 | ColumnKind.Binary => 1
        case _ => 0
      (leaf.repetition, slow)
    leaves.zipWithIndex.minByOption((leaf, _) => cost(leaf)).fold(0)(_._2)

  private val ConvertedMapKeyValue = 2

  /**
   * The logical member DuckDB writes on a leaf whose type was never given, as for an untyped `[]`
   * or `MAP {}`. Such a leaf holds no values, so an INT32 or INT64 one reads as the plain integer
   * kind.
   */
  private val LogicalUnknown = 11

  /** Deeper columns are refused, so a damaged file cannot use up the stack. */
  private val MaxDepth = 64

  /** One element of the schema and all that is inside it. */
  private final case class Tree(element: SchemaEle, children: Vector[Tree]):
    def group: Boolean = element.physical < 0
    def repeated: Boolean = element.repetition.contains(ParquetFormat.RepetitionRepeated)
    def optional: Boolean = element.repetition.contains(ParquetFormat.RepetitionOptional)
    def list: Boolean =
      element.converted.contains(ParquetFormat.ConvertedList) || element.logical.contains(
        ParquetFormat.LogicalList,
      )
    def map: Boolean =
      element.converted.exists(found =>
        found == ParquetFormat.ConvertedMap || found == ConvertedMapKeyValue,
      ) ||
        element.logical.contains(ParquetFormat.LogicalMap)

  /** Ends the walk with the reason why the column cannot be read. */
  private final class Refused(val reason: String) extends RuntimeException(reason)

  /** The shape of a column from its schema elements, or why it cannot be read. */
  def of(elements: Vector[SchemaEle]): Either[String, NestedShape] =
    val name = elements.headOption.fold("")(_.name)
    try
      val (tree, _) = treeOf(elements, 0, name)
      Right[String, NestedShape](shapeOf(tree, name, 0, 0, 0))
    catch case refused: Refused => Left[String, NestedShape](refused.reason)

  private def refuse(reason: String): Nothing = throw new Refused(reason)

  private def treeOf(
      elements: Vector[SchemaEle],
      depth: Int,
      name: String,
  ): (Tree, Vector[SchemaEle]) =
    if depth > MaxDepth then refuse(s"column '$name' has more than $MaxDepth levels")
    elements match
      case element +: rest =>
        val (children, left) =
          Iterator.range(0, element.numChildren).foldLeft((Vector.empty[Tree], rest)) {
            case ((found, from), _) =>
              val (child, next) = treeOf(from, depth + 1, name)
              (found :+ child, next)
          }
        (Tree(element, children), left)
      case _ => refuse(s"the schema of column '$name' ends too early")

  /**
   * `definition` and `repetition` count the groups around `tree`. A slot for it exists from
   * definition level `exists`, which is that of the innermost list: a null struct still has a slot
   * for each of its fields. `path` is for messages.
   */
  private def shapeOf(
      tree: Tree,
      path: String,
      exists: Int,
      definition: Int,
      repetition: Int,
  ): NestedShape =
    if tree.repeated then
      // A repeated field without a list around it is a list that is never null.
      val element = contentOf(tree, path, definition + 1, definition + 1, repetition + 1)
      listOf(element, definition, repetition)
    else
      val present = if tree.optional then definition + 1 else definition
      contentOf(tree, path, exists, present, repetition)

  /**
   * The shape of `tree` without its own repetition: a slot from `exists`, a value at `present`.
   */
  private def contentOf(
      tree: Tree,
      path: String,
      exists: Int,
      present: Int,
      repetition: Int,
  ): NestedShape =
    def struct: NestedShape =
      val children =
        tree.children.map(child => shapeOf(child, under(path, child), exists, present, repetition))
      val fields = tree.children
        .zip(children)
        .map((child, shape) => ColumnField(child.element.name, shape.kind))
      Struct(ColumnKind.Struct(fields), present, children)

    if !tree.group then
      val leaf = ParquetMeta.leafOf(tree.element).copy(name = path, optional = present > exists)
      val schema =
        if leaf.logical.contains(LogicalUnknown) &&
          (leaf.physical == ParquetFormat.TypeInt32 || leaf.physical == ParquetFormat.TypeInt64)
        then leaf.copy(logical = Some(ParquetFormat.LogicalInteger))
        else leaf
      schema.kind match
        case ColumnKind.Unsupported(reason) => refuse(reason)
        case _ => Leaf(schema, exists, present, repetition)
    else if tree.children.isEmpty then refuse(s"column '$path' is a struct without fields")
    else if tree.list then
      tree.children match
        case Vector(middle) if middle.repeated =>
          listOf(
            elementOf(middle, tree.element.name, path, present + 1, repetition + 1),
            present,
            repetition,
          )
        case _ => refuse(s"column '$path' is a list without a repeated field")
    else if tree.map then
      tree.children match
        case Vector(entries) if entries.repeated && entries.children.sizeIs == 2 =>
          val children = entries.children.map(child =>
            shapeOf(child, under(path, child), present + 1, present + 1, repetition + 1),
          )
          children.map(_.kind) match
            case Vector(key, value) =>
              Repeated(ColumnKind.Map(key, value), present, repetition + 1, children)
            case _ => refuse(s"column '$path' is a map without a key and a value")
        case _ => refuse(s"column '$path' is a map without a key and a value")
    else struct

  private def listOf(element: NestedShape, definition: Int, repetition: Int): NestedShape =
    Repeated(ColumnKind.List(element.kind), definition, repetition + 1, Vector(element))

  /**
   * The element of a list, where `middle` is its repeated field. New files have a group with one
   * field there, which is the element. In old files the repeated field can be the element. These
   * are the rules of the format for telling them apart.
   */
  private def elementOf(
      middle: Tree,
      list: String,
      path: String,
      definition: Int,
      repetition: Int,
  ): NestedShape =
    middle.children match
      case Vector(only)
          if !only.repeated && !middle.list && !middle.map && middle.element.name != "array" &&
            middle.element.name != s"${list}_tuple" =>
        shapeOf(only, under(path, only), definition, definition, repetition)
      case _ => contentOf(middle, path, definition, definition, repetition)

  private def under(path: String, child: Tree): String = s"$path.${child.element.name}"
