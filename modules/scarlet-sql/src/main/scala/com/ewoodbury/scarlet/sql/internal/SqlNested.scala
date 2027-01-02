package com.ewoodbury.scarlet.sql.internal

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}
import java.util.Locale

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ScarletFailure}
import com.ewoodbury.scarlet.sql.internal.SqlConvert.Frame

/**
 * Reading inside structs, lists and maps: `s.a`, `s['a']`, `l[1]`, `m['key']`, and any chain of
 * them such as `t.s.a.b` or `l[1][2]`.
 *
 * The parser gives most of these as a column. Much of the binder looks a column up by its name, so
 * a select that has one is copied, each access is computed as a hidden column, and the copy names
 * that column in its place. The rest of the binder then sees ordinary columns.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Var",
    "org.wartremover.warts.ToString", // The parser prints every expression.
  ),
)
private[sql] object SqlNested:

  /**
   * Ends the name of a column that has an index or more than one qualifier. No table column has
   * such a name, so code that does not know about nested access cannot take `l[1]` for `l`.
   */
  private val Mark = " "

  /** Called once for each column of a new statement, before it is shared. */
  def mark(column: Column): Unit =
    val name = SqlNames.column(column)
    if name != null && !marked(column) &&
      (column.getArrayConstructor != null || qualifiers(column).sizeIs > 1)
    then column.setColumnName(name + Mark)

  def marked(column: Column): Boolean =
    val name = SqlNames.column(column)
    name != null && name.endsWith(Mark)

  /** The failure for a marked column that no struct, list or map in FROM explains. */
  def refuse(column: Column): Nothing =
    if column.getArrayConstructor == null then
      throw ScarletFailure.unsupported("a schema or database name is not supported")
    else throw ScarletFailure.unsupported(s"an array index is not supported here: $column")

  private[sql] final case class Access(
      base: Int,
      fields: Vector[String],
      index: Option[Expression],
  ):

    /** Two accesses of one key read the same. Two `?` need not have the same value. */
    def key: Option[String] =
      Some((base, fields.map(lower), index.map(_.toString)).toString)
        .filterNot(text => index.isDefined && text.contains("?"))

  /**
   * The columns that hold the accesses of one select so far, by [[Access.key]]. The same access is
   * one column, so that a group key and a select item are the same.
   */
  type Placed = Map[String, String]

  private val none: Placed = Map.empty[String, String]

  /** `where`, with each access in it computed. */
  def where(expr: Option[Expression], frame: Frame): (Option[Expression], Frame, Placed) =
    expr.filter(found => reads(Vector(found), frame)) match
      case None => (expr, frame, none)
      case Some(original) =>
        val own = copy(original)
        val (ready, placed) = place(Vector(own), frame, none)
        (Some(own), ready, placed)

  /** The select, with each access outside FROM and WHERE computed. */
  def select(plain: PlainSelect, frame: Frame, placed: Placed): (PlainSelect, Frame) =
    if !reads(partsOf(plain), frame) then (plain, frame)
    else
      val own = copy(plain)
      SqlConvert.itemsOf(own).foreach(nameItem(_, frame))
      val (ready, _) = place(partsOf(own), frame, placed)
      if own.getDistinct != null then sortByPlace(own)
      (own, ready)

  /** Whether an expression, or a subquery in it, has an access to compute. */
  private def reads(exprs: Vector[Expression], frame: Frame): Boolean =
    !exprs.forall(SqlNestedReads.simple) && {
      val within = SqlNestedReads.in(exprs)
      within.columns.exists(resolve(frame, _).isDefined) ||
      within.subqueries.exists { inner =>
        SqlNestedFrom.needed(inner.body, frame.tables) ||
        inner.outside.exists(ofOuter(frame, _).isDefined)
      }
    }

  private def place(
      exprs: Vector[Expression],
      frame: Frame,
      placed: Placed,
  ): (Frame, Placed) =
    val within = SqlNestedReads.in(exprs)
    val tables = within.subqueries.foldLeft(frame.tables) { (known, inner) =>
      if inner.star then known else SqlNestedFrom.computed(inner.body, known)
    }
    val outer = within.subqueries
      .flatMap(_.outside)
      .filter(column => ofOuter(frame, column).isDefined)
    placeAll(within.columns ++ outer, frame.copy(tables = tables), placed)

  /** An access in a subquery to a table of the outer query, which it names. */
  private def ofOuter(frame: Frame, column: Column): Option[Access] =
    val table = qualifiers(column).headOption
    val named = table.exists(name => tablesOf(frame).exists(_.equalsIgnoreCase(name)))
    if named then resolve(frame, column) else None

  /** A field of the struct in column `at`. */
  def field(frame: Frame, at: Int, name: String): (Frame, Int) =
    frame.bind(fieldOf(frame, at, name))

  /** `value[key]`: an element of a list, a value of a map, or a field of a struct. */
  def index(frame: Frame, at: Int, key: Expression): (Frame, Int) =
    val (placed, expr) = indexOf(frame, at, key)
    placed.bind(expr)

  def bindArray(array: ArrayExpression, frame: Frame): (Frame, Int) =
    if array.getIndexExpression == null then noSlice(array)
    val (placed, at) = SqlExpr.side(array.getObjExpression, frame)
    index(placed, at, array.getIndexExpression)

  def bindField(get: RowGetExpression, frame: Frame): (Frame, Int) =
    val (placed, at) = SqlExpr.side(get.getExpression, frame)
    field(placed, at, SqlNames.bare(get.getColumnName))

  private val extracts =
    Set("list_extract", "array_extract", "list_element", "struct_extract")
  private val contains = Set("list_contains", "array_contains", "list_has", "array_has")
  private val sizes = Set("cardinality", "array_length")

  def mentioned(function: Function): Boolean =
    function.getName != null && {
      val name = lower(function.getName)
      extracts(name) || contains(name) || sizes(name)
    }

  def boolean(function: Function): Boolean =
    function.getName != null && contains(lower(function.getName))

  def bind(function: Function, frame: Frame): (Frame, Int) =
    SqlConvert.scalarFunction(function)
    val name = lower(function.getName)
    SqlConvert.arguments(function) match
      case List(only) if sizes(name) =>
        val (placed, at) = SqlExpr.side(only, frame)
        sized(placed, at).getOrElse(notFor(name, placed, at))
      case List(value, key) if extracts(name) =>
        val (placed, at) = SqlExpr.side(value, frame)
        index(placed, at, key)
      case List(list, value) if contains(name) =>
        val (placed, at) = SqlExpr.side(list, frame)
        val kind = SqlConvert.kindAt(placed, at) match
          case ColumnKind.List(element) => element
          case _ => notFor(name, placed, at)
        val (ready, wanted) = keyOf(value, kind, placed)
        ready.bind(applied(ready, at, wanted, ColumnExpr.HasElement(at, wanted), name))
      case _ => SqlConvert.unsupported(function)

  /** The number of elements, when column `at` is a list or a map. */
  def sized(frame: Frame, at: Int): Option[(Frame, Int)] = SqlConvert.kindAt(frame, at) match
    case ColumnKind.List(_) | ColumnKind.Map(_, _) => Some(frame.bind(ColumnExpr.Size(at)))
    case _ => None

  /** `length` and `len` also take text, and in DuckDB they do not take a map. */
  def listLength(frame: Frame, at: Int): Option[(Frame, Int)] =
    SqlConvert.kindAt(frame, at) match
      case ColumnKind.List(_) => sized(frame, at)
      case _ => None

  private def fieldOf(frame: Frame, at: Int, name: String): ColumnExpr =
    SqlConvert.kindAt(frame, at) match
      case kind @ ColumnKind.Struct(fields) =>
        fields.indexWhere(_.name.equalsIgnoreCase(name)) match
          case -1 => throw ScarletFailure.user(s"$name is not a field of ${kind.label}")
          case place => ColumnExpr.Field(at, place)
      case other =>
        throw ScarletFailure.user(s"${other.label} has no field $name")

  private def indexOf(frame: Frame, at: Int, key: Expression): (Frame, ColumnExpr) =
    SqlConvert.kindAt(frame, at) match
      case ColumnKind.Struct(_) =>
        SqlConvert.unwrap(key) match
          case name: StringValue => (frame, fieldOf(frame, at, name.getValue.replace("''", "'")))
          case _ => throw ScarletFailure.unsupported("a struct is read with the name of a field")
      case ColumnKind.List(_) =>
        val (placed, wanted) = keyOf(key, ColumnKind.Int64, frame)
        (placed, applied(placed, at, wanted, ColumnExpr.Element(at, wanted), "an index"))
      case ColumnKind.Map(held, _) =>
        val (placed, wanted) = keyOf(key, held, frame)
        (placed, applied(placed, at, wanted, ColumnExpr.Lookup(at, wanted), "a key"))
      case other => throw ScarletFailure.unsupported(s"an index into ${other.label}")

  /** The column of a key. A null has no kind of its own, so it takes `kind`. */
  private def keyOf(key: Expression, kind: ColumnKind, frame: Frame): (Frame, Int) =
    if SqlParams.isNull(key) then SqlParams.nullColumn(kind, frame)
    else SqlExpr.side(key, frame)

  /** `expr` when it takes the kinds of columns `at` and `wanted`. */
  private def applied(
      frame: Frame,
      at: Int,
      wanted: Int,
      expr: ColumnExpr,
      what: String,
  ): ColumnExpr =
    if ColumnExpr.resultKind(expr, SqlConvert.schema(frame)).isEmpty then
      val (held, asked) = (SqlConvert.kindAt(frame, at), SqlConvert.kindAt(frame, wanted))
      throw ScarletFailure.unsupported(
        s"$what of ${asked.label} for ${held.label} is not supported",
      )
    expr

  private def notFor(name: String, frame: Frame, at: Int): Nothing =
    throw ScarletFailure.unsupported(
      s"$name of ${SqlConvert.kindAt(frame, at).label} is not supported",
    )

  private def noSlice(expr: Expression): Nothing =
    throw ScarletFailure.unsupported(s"a slice of a list is not supported: $expr")

  /** The qualifiers of a column, outermost first. */
  private[sql] def qualifiers(column: Column): Vector[String] =
    Option(column.getTable)
      .flatMap(table => Option(table.getNameParts))
      .toVector
      .flatMap(_.asScala)
      .map(SqlNames.bare)
      .filter(part => part != null && part.nonEmpty)
      .reverse

  private def tablesOf(frame: Frame): Vector[String] = frame.scopes.map(_._1) ++ frame.names

  private def nameOf(column: Column): String = SqlNames.column(column).stripSuffix(Mark)

  /**
   * What a column reads, or None when it is a plain column. A table wins over a struct column of
   * the same name, as in DuckDB.
   */
  private[sql] def resolve(frame: Frame, column: Column): Option[Access] =
    if SqlNames.column(column) == null then None
    else
      val names = qualifiers(column) :+ nameOf(column)
      val tables = tablesOf(frame)
      val index = Option(column.getArrayConstructor).map(only(_, column))
      def from(base: Column, fields: Vector[String]): Option[Access] =
        SqlFrom
          .owned(frame, base)
          .filter { at =>
            if fields.isEmpty then index.isDefined
            else
              SqlConvert.kindAt(frame, at) match
                case ColumnKind.Struct(_) => true
                case _ => false
          }
          .map(Access(_, fields, index))
      val ofTable = names match
        case table +: name +: fields if tables.exists(_.equalsIgnoreCase(table)) =>
          val base = new Column(new Table(table), name)
          if fields.isEmpty && index.isEmpty && SqlFrom.owned(frame, base).isDefined then
            return None
          from(base, fields)
        case _ => None
      ofTable.orElse(names.headOption.flatMap { first =>
        from(new Column(first), names.drop(1))
      })

  private def only(array: ArrayConstructor, column: Column): Expression =
    val keys = Option(array.getExpressions).toVector.flatMap(_.asScala)
    keys match
      case Vector(_: RangeExpression | _: JsonExpression | _: NumericBind) => noSlice(column)
      case Vector(key) => key
      case _ => throw ScarletFailure.unsupported(s"$column is not supported")

  private def placeAll(
      columns: Vector[Column],
      frame: Frame,
      placed: Placed,
  ): (Frame, Placed) =
    columns.foldLeft((frame, placed)) { case ((current, known), column) =>
      resolve(current, column).fold((current, known)) { access =>
        access.key.flatMap(known.get) match
          case Some(name) =>
            rename(column, name)
            (current, known)
          case None =>
            val (ready, name) = compute(current, column, access, "")
            rename(column, name)
            (ready, access.key.fold(known)(key => known + (key -> name)))
      }
    }

  private def rename(column: Column, name: String): Unit =
    column.setTable(null)
    column.setArrayConstructor(null)
    column.setColumnName(name)

  /** The frame with what `column` reads, and the name of that column. */
  private[sql] def compute(
      frame: Frame,
      column: Column,
      access: Access,
      end: String,
  ): (Frame, String) =
    val start: (Frame, Option[ColumnExpr], Int) = (frame, None, access.base)
    val steps =
      access.fields.map(name => (f: Frame, at: Int) => (f, fieldOf(f, at, name))) ++
        access.index.map(key => (f: Frame, at: Int) => indexOf(f, at, key))
    val (ready, last, _) = steps.foldLeft(start) { case ((current, waiting, base), step) =>
      val (held, at) = waiting.fold((current, base))(current.bind)
      val (next, expr) = step(held, at)
      (next, Some(expr), at)
    }
    val name = free(ready, column.toString.replace(Mark + "[", "[").stripSuffix(Mark), end)
    (last.fold(ready)(expr => ready.bind(expr, name)), name)

  /** The text of the access, so that messages and plans show it. */
  private def free(frame: Frame, text: String, end: String): String =
    val used = SqlConvert.schema(frame).map(_.name)
    Iterator
      .single(text + end)
      .concat(Iterator.from(2).map(n => s"$text #$n$end"))
      .find(name => !used.exists(_.equalsIgnoreCase(name)))
      .getOrElse(text + end)

  /** An item without an alias is named after the field, or shows the index, as in DuckDB. */
  private def nameItem(item: SelectItem[?], frame: Frame): Unit =
    SqlConvert.unwrap(SqlConvert.expressionOf(item)) match
      case column: Column if item.getAlias == null =>
        resolve(frame, column).foreach { access =>
          val name = access.index.fold(nameOf(column))(key => s"${nameOf(column)}[$key]")
          item.setAlias(new Alias(name, false))
        }
      case _ => ()

  /**
   * After DISTINCT only the listed columns are left, so a sort key names the place of its item.
   */
  private def sortByPlace(plain: PlainSelect): Unit =
    val items = SqlConvert.itemsOf(plain).map(item => SqlConvert.expressionOf(item).toString)
    Option(plain.getOrderByElements).toVector.flatMap(_.asScala).foreach { element =>
      val at = items.indexOf(element.getExpression.toString)
      if at >= 0 then element.setExpression(new LongValue(at.toLong + 1L))
    }

  /** The expressions of a select that run after WHERE. */
  private[sql] def partsOf(plain: PlainSelect): Vector[Expression] =
    val items = SqlConvert.itemsOf(plain).map(_.getExpression)
    val groups = Option(plain.getGroupBy).toVector.flatMap { group =>
      val lists = Option(group.getGroupByExpressionList) ++
        Option(group.getGroupingSets).toVector.flatMap(_.asScala)
      lists.toVector.flatMap(_.asScala).collect { case expr: Expression => expr }
    }
    val order = Option(plain.getOrderByElements).toVector.flatMap(_.asScala).map(_.getExpression)
    val windows = Option(plain.getWindowDefinitions).toVector.flatMap(_.asScala).flatMap(windowed)
    (items.toVector ++ groups ++ Vector(plain.getHaving, plain.getQualify) ++ order ++ windows)
      .filter(_ != null)

  private[sql] def windowed(window: WindowDefinition): Vector[Expression] =
    Option(window.getPartitionExpressionList).toVector.flatMap(_.asScala) ++
      Option(window.getOrderByElements).toVector.flatMap(_.asScala).map(_.getExpression)

  private def lower(name: String): String = name.toLowerCase(Locale.ROOT)

  /** A copy that shares nothing. The parsed statement is in a cache and must not change. */
  private[sql] def copy[A <: java.io.Serializable](node: A): A =
    val bytes = new ByteArrayOutputStream(4096)
    val out = new ObjectOutputStream(bytes)
    out.writeObject(node)
    out.close()
    val in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray))
    node.getClass.cast(in.readObject())
