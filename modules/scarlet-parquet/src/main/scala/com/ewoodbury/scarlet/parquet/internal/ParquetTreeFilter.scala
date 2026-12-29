package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * One conjunct that reads several columns, or one column more than once, as selections.
 *
 * `AND` narrows a selection part by part, and `OR` marks the rows any part keeps, so each compare
 * runs its own typed loop or its dictionary mask instead of a walk of the tree per row. A part
 * that reads one dictionary-coded column is decided once per dictionary entry. A row is kept
 * unless the predicate is false for it, and that rule passes through `AND` and `OR` but not
 * through `NOT`, so a `NOT` over several columns has no such form.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Recursion",
  ),
)
private[parquet] object ParquetTreeFilter:

  /** Decodes a leaf's chunk on first use, dictionary codes left as codes. */
  trait Load:
    def chunk(leaf: Int): ReusableChunk

  trait Node:
    /** Writes the rows of `sel(0 until count)` to keep into `out`, returns how many. */
    def filter(load: Load, sel: Array[Int], count: Int, out: Array[Int]): Int

  /** The tree of `predicate`, or None for a shape only the row evaluator decides. */
  def of(predicate: TablePredicate, schema: Array[ColumnField]): Option[Node] =
    val leaves = columns(predicate).distinct.map(name => schema.indexWhere(_.name == name))
    if leaves.contains(-1) then None
    else
      leaves match
        case Vector(leaf) => Some(new OneColumn(leaf, schema(leaf), predicate))
        case _ =>
          predicate match
            case TablePredicate.And(_, _) => parts(ands(predicate), schema).map(new AllOf(_))
            case TablePredicate.Or(_, _) => parts(ors(predicate), schema).map(new AnyOf(_))
            case _ => None

  private def ands(predicate: TablePredicate): Vector[TablePredicate] = predicate match
    case TablePredicate.And(left, right) => ands(left) ++ ands(right)
    case other => Vector(other)

  private def ors(predicate: TablePredicate): Vector[TablePredicate] = predicate match
    case TablePredicate.Or(left, right) => ors(left) ++ ors(right)
    case other => Vector(other)

  private def columns(predicate: TablePredicate): Vector[String] = predicate match
    case TablePredicate.Compare(column, _, _) => Vector(column)
    case TablePredicate.IsNull(column) => Vector(column)
    case TablePredicate.IsNotNull(column) => Vector(column)
    case TablePredicate.And(left, right) => columns(left) ++ columns(right)
    case TablePredicate.Or(left, right) => columns(left) ++ columns(right)
    case TablePredicate.Not(input) => columns(input)

  private def parts(
      members: Vector[TablePredicate],
      schema: Array[ColumnField],
  ): Option[Array[Node]] =
    val built = members.map(of(_, schema))
    Option.when(built.forall(_.isDefined))(built.flatten.toArray)

  private final class AllOf(parts: Array[Node]) extends Node:
    private val first = new Array[Int](ParquetChunkDecode.ChunkSize)
    private val second = new Array[Int](ParquetChunkDecode.ChunkSize)

    def filter(load: Load, sel: Array[Int], count: Int, out: Array[Int]): Int =
      var in = sel
      var kept = count
      var part = 0
      while part < parts.length && kept > 0 do
        val target =
          if part == parts.length - 1 then out else if in eq first then second else first
        kept = parts(part).filter(load, in, kept, target)
        in = target
        part += 1
      kept

  private final class AnyOf(parts: Array[Node]) extends Node:
    private val hits = new Array[Int](ParquetChunkDecode.ChunkSize)
    private val marked = new Array[Boolean](ParquetChunkDecode.ChunkSize)

    def filter(load: Load, sel: Array[Int], count: Int, out: Array[Int]): Int =
      var part = 0
      while part < parts.length do
        val found = parts(part).filter(load, sel, count, hits)
        var i = 0
        while i < found do
          marked(hits(i)) = true
          i += 1
        part += 1
      var kept = 0
      var i = 0
      while i < count do
        val row = sel(i)
        out(kept) = row
        kept += (if marked(row) then 1 else 0)
        marked(row) = false
        i += 1
      kept

  /** Any predicate of one column: a mask per dictionary entry, or the row evaluator. */
  private final class OneColumn(leaf: Int, field: ColumnField, predicate: TablePredicate)
      extends Node:
    private val simple: Option[ParquetChunkDecode.SingleColStage] =
      val members = ands(predicate)
      Option.when(members.forall(ParquetChunkDecode.isSimpleSingleCol))(
        new ParquetChunkDecode.SingleColStage(leaf, field, members),
      )
    private var last: Dictionary = null
    private var mask: Array[Boolean] = null
    private lazy val keepsNull: Boolean =
      val absent = WideInput.allNull(field, 1).toColumn
      keeps(absent, 0)

    private def keeps(column: WideColumn, row: Int): Boolean =
      ParquetPredicateEval
        .compiled(predicate, Map(field.name -> column))
        .eval(row) != ParquetPredicateEval.False

    /** What each entry of `dict` decides, or null when its values are not this column's. */
    private def maskOf(dict: Dictionary): Array[Boolean] =
      if !(last eq dict) then
        last = dict
        mask = entries(dict) match
          case Some(column) =>
            val eval = ParquetPredicateEval.compiled(predicate, Map(field.name -> column))
            Array.tabulate(column.length)(eval.eval(_) != ParquetPredicateEval.False)
          case None => null
      mask

    private def entries(dict: Dictionary): Option[WideColumn] = (field.kind, dict) match
      case (ColumnKind.Utf8, Dictionary.Strings(entries)) =>
        Some(WideInput.ownedStrings(field.name, entries.all).toColumn)
      case (ColumnKind.Int64, Dictionary.Ints(values, _)) =>
        Some(WideInput.ownedLongs(field.name, values).toColumn)
      case (ColumnKind.Int32, Dictionary.Ints(values, _)) =>
        Some(WideInput.ownedInts(field.name, values.map(_.toInt)).toColumn)
      case (ColumnKind.Date, Dictionary.Ints(values, _)) =>
        Some(WideInput.dates(field.name, values.map(_.toInt)).toColumn)
      case _ => None

    def filter(load: Load, sel: Array[Int], count: Int, out: Array[Int]): Int =
      val chunk = load.chunk(leaf)
      simple match
        case Some(stage) => stage.filter(chunk, sel, count, out)
        case None =>
          val coded =
            if !chunk.codesOnly then null
            else chunk.dictionary.fold(null: Array[Boolean])(maskOf(_))
          if coded != null then byCode(chunk, coded, sel, count, out)
          else if listed.length > 0 then byList(chunk, sel, count, out)
          else
            ParquetPredicateEval
              .rowStage(
                ParquetPredicateEval.compiled(predicate, Map(field.name -> chunk.toWideColumn)),
              )
              .keep(sel, count, out)

    /** The values of an `IN` list over ints or longs, else none. */
    private val listed: Array[Long] =
      val values = ors(predicate).map {
        case TablePredicate.Compare(_, TableCompareOp.Eq, Cell.Int32(value))
            if field.kind == ColumnKind.Int32 =>
          Some(value.toLong)
        case TablePredicate.Compare(_, TableCompareOp.Eq, Cell.Date(value))
            if field.kind == ColumnKind.Date =>
          Some(value.toLong)
        case TablePredicate.Compare(_, TableCompareOp.Eq, Cell.Int64(value))
            if field.kind == ColumnKind.Int64 =>
          Some(value)
        case _ => None
      }
      if values.forall(_.isDefined) then values.flatten.toArray else Array.emptyLongArray

    /** A null row is in no list. */
    private def byList(
        chunk: ReusableChunk,
        sel: Array[Int],
        count: Int,
        out: Array[Int],
    ): Int =
      chunk.materialize()
      val present = if chunk.allPresent then null else chunk.present
      if field.kind == ColumnKind.Int64 then longsIn(chunk.longs, present, sel, count, out)
      else intsIn(chunk.ints, present, sel, count, out)

    private def intsIn(
        values: Array[Int],
        present: Array[Boolean],
        sel: Array[Int],
        count: Int,
        out: Array[Int],
    ): Int =
      var kept = 0
      var i = 0
      while i < count do
        val row = sel(i)
        out(kept) = row
        if (present == null || present(row)) && inList(values(row).toLong, 0) then kept += 1
        i += 1
      kept

    private def longsIn(
        values: Array[Long],
        present: Array[Boolean],
        sel: Array[Int],
        count: Int,
        out: Array[Int],
    ): Int =
      var kept = 0
      var i = 0
      while i < count do
        val row = sel(i)
        out(kept) = row
        if (present == null || present(row)) && inList(values(row), 0) then kept += 1
        i += 1
      kept

    @scala.annotation.tailrec
    private def inList(value: Long, at: Int): Boolean =
      at < listed.length && (listed(at) == value || inList(value, at + 1))

    private def byCode(
        chunk: ReusableChunk,
        mask: Array[Boolean],
        sel: Array[Int],
        count: Int,
        out: Array[Int],
    ): Int =
      val codes = chunk.codes
      val present = if chunk.allPresent then null else chunk.present
      val nulls = present != null && keepsNull
      var kept = 0
      var i = 0
      while i < count do
        val row = sel(i)
        out(kept) = row
        val pass = if present == null || present(row) then mask(codes(row)) else nulls
        kept += (if pass then 1 else 0)
        i += 1
      kept

  /**
   * Rows where `op` holds between two columns of one stored width. A null on either side does not
   * match. -1 when the two chunks hold other kinds, which [[ParquetPredicateEval]] decides.
   */
  def pair(
      op: TableCompareOp,
      left: ReusableChunk,
      right: ReusableChunk,
      sel: Array[Int],
      count: Int,
      out: Array[Int],
  ): Int =
    val narrow = left.field.kind == right.field.kind && (left.field.kind match
      case ColumnKind.Int32 | ColumnKind.Date => true
      case _ => false)
    val wide = left.field.kind == right.field.kind && (left.field.kind match
      case ColumnKind.Int64 | ColumnKind.Timestamp => true
      case _ => false)
    val ordered = op != TableCompareOp.Like && op != TableCompareOp.Unlike
    if !ordered || !(narrow || wide) then -1
    else
      left.materialize()
      right.materialize()
      val pl = if left.allPresent then null else left.present
      val pr = if right.allPresent then null else right.present
      inline def loop(inline test: Int => Boolean): Int =
        var kept = 0
        var i = 0
        while i < count do
          val row = sel(i)
          out(kept) = row
          val pass = (pl == null || pl(row)) && (pr == null || pr(row)) && test(row)
          kept += (if pass then 1 else 0)
          i += 1
        kept
      if narrow then
        val (x, y) = (left.ints, right.ints)
        op match
          case TableCompareOp.Gt => loop(r => x(r) > y(r))
          case TableCompareOp.Ge => loop(r => x(r) >= y(r))
          case TableCompareOp.Lt => loop(r => x(r) < y(r))
          case TableCompareOp.Le => loop(r => x(r) <= y(r))
          case TableCompareOp.Eq => loop(r => x(r) == y(r))
          case _ => loop(r => x(r) != y(r))
      else
        val (x, y) = (left.longs, right.longs)
        op match
          case TableCompareOp.Gt => loop(r => x(r) > y(r))
          case TableCompareOp.Ge => loop(r => x(r) >= y(r))
          case TableCompareOp.Lt => loop(r => x(r) < y(r))
          case TableCompareOp.Le => loop(r => x(r) <= y(r))
          case TableCompareOp.Eq => loop(r => x(r) == y(r))
          case _ => loop(r => x(r) != y(r))
