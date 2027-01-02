package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.relational.{
  ExpressionList,
  ParenthesedExpressionList,
}
import net.sf.jsqlparser.schema.{Column, Table as SqlTable}
import net.sf.jsqlparser.statement.Statement
import net.sf.jsqlparser.statement.create.table.{ColumnDefinition, CreateTable}
import net.sf.jsqlparser.statement.create.view.CreateView
import net.sf.jsqlparser.statement.delete.Delete
import net.sf.jsqlparser.statement.drop.Drop
import net.sf.jsqlparser.statement.insert.Insert
import net.sf.jsqlparser.statement.select.{PlainSelect, Select, Values}
import net.sf.jsqlparser.statement.update.Update

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.*
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ScarletFailure, TypedSet, WideInput}
import com.ewoodbury.scarlet.sql.QueryResult

/**
 * Session tables and views in an [[EngineCatalog]]: CREATE/DROP TABLE, CTAS, INSERT, CREATE/DROP
 * VIEW.
 *
 * Resolution keeps caller-supplied tables read-only and reports a referenced name that is both in
 * the caller map and in the catalog as an ambiguity. Every write executes eagerly and atomically
 * under the catalog lock; a failed statement leaves the previous snapshot untouched.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.IsInstanceOf",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.IterableOps",
    "org.wartremover.warts.RedundantConversions",
    "org.wartremover.warts.Nothing",
  ),
)
private[sql] object SqlCatalog:

  final case class Binding(
      catalog: EngineCatalog,
      snapshot: EngineSnapshot,
      caller: Map[String, Dataset[Row]],
  )

  val binding: scala.util.DynamicVariable[Option[Binding]] =
    scala.util.DynamicVariable(None)

  def withCatalog[A](
      catalog: Option[EngineCatalog],
      tables: Map[String, Dataset[Row]],
  )(body: => A): A =
    catalog match
      case None => binding.withValue(None)(body)
      case Some(owned) =>
        val snap = owned.snapshot()
        binding.withValue(Some(Binding(owned, snap, tables)))(body)

  /** Caller tables plus the visible catalog tables, without hiding a same-named caller table. */
  def effectiveTables(tables: Map[String, Dataset[Row]]): Map[String, Dataset[Row]] =
    binding.value match
      case None => tables
      case Some(active) =>
        val lower = tables.keys.map(_.toLowerCase(Locale.ROOT)).toSet
        val snapshot = active.snapshot
        val catalogTables = snapshot.tables.filter((name, _) => !lower.contains(name))
        catalogTables ++ tables

  /** Whether `name` resolves to a catalog view rather than a table visible in `tables`. */
  def isViewResolution(tables: Map[String, Dataset[Row]], name: String): Boolean =
    !tables.exists((key, _) => key.equalsIgnoreCase(name)) &&
      binding.value.exists(active => active.snapshot.findView(name).isDefined)

  /** Resolves one relation name, applying CTE precedence, temp shadowing and collision checks. */
  def lookup(tables: Map[String, Dataset[Row]], name: String): Option[Dataset[Row]] =
    val host = tables.find((key, _) => key.equalsIgnoreCase(name)).map(_._2)
    binding.value match
      case None => host
      case Some(active) =>
        val snap = active.snapshot
        val relation = snap.find(name)
        if SqlViews.inView then
          host.orElse(relation.map {
            case table: EngineTable => table.rows
            case view: EngineView => SqlViews.rowsOf(view, snap)
          })
        else
          val caller = active.caller
            .find((key, _) => key.equalsIgnoreCase(name))
            .map(_._2)
          (host, caller, relation) match
            case (Some(found), Some(supplied), Some(_)) if found eq supplied =>
              throw ambiguous(name)
            case (Some(found), Some(supplied), Some(_)) if !(found eq supplied) =>
              Some(found) // a CTE shadows both
            case (Some(found), _, _) => Some(found)
            case (None, Some(_), Some(_)) => throw ambiguous(name)
            case (None, _, Some(table: EngineTable)) => Some(table.rows)
            case (None, _, Some(view: EngineView)) => Some(SqlViews.rowsOf(view, snap))
            case _ => None

  private def ambiguous(name: String): Nothing =
    throw ScarletFailure.user(
      s"""table name "$name" is ambiguous: it is both a caller-supplied table and a catalog table""",
    )

  def isWrite(parsed: Statement): Boolean = parsed match
    case _: CreateTable | _: CreateView | _: Insert | _: Drop => true
    case _ => false

  /** Handles a write statement; None means the statement is an ordinary select. */
  def handle(
      parsed: Statement,
      tables: Map[String, Dataset[Row]],
      explainOnly: Boolean,
  ): Option[QueryResult] =
    parsed match
      case create: CreateTable =>
        Some(if explainOnly then explainWrite() else lockedWrite(create, tables))
      case create: CreateView =>
        Some(if explainOnly then explainWrite() else lockedWrite(create, tables))
      case insert: Insert =>
        Some(if explainOnly then explainWrite() else lockedWrite(insert, tables))
      case drop: Drop =>
        Some(if explainOnly then explainWrite() else lockedWrite(drop, tables))
      case update: Update =>
        refuseViewWrite(update.getTable, "UPDATE")
        None
      case delete: Delete =>
        refuseViewWrite(delete.getTable, "DELETE")
        None
      case _ => None

  private def lockedWrite(parsed: Statement, tables: Map[String, Dataset[Row]]): QueryResult =
    val b = active()
    b.catalog.write { snapshot =>
      val fresh = b.copy(snapshot = snapshot)
      val result = binding.withValue(Some(fresh)) {
        parsed match
          case create: CreateTable => createTable(create, tables)
          case create: CreateView => createView(create)
          case insert: Insert => insertRows(insert, tables)
          case drop: Drop => dropRelation(drop)
          case other => throw new IllegalArgumentException(s"not a write: $other")
      }
      val (main, temporary) = b.catalog.committed
      (main, temporary, result)
    }

  private def explainWrite(): QueryResult = emptyResult()

  private def active(): Binding =
    binding.value.getOrElse {
      throw ScarletFailure.user("this statement needs a ScarletEngine: SQL tables are per engine")
    }

  /** UPDATE and DELETE name a view as a base table only; a view is refused by name. */
  private def refuseViewWrite(table: net.sf.jsqlparser.schema.Table, verb: String): Unit =
    if table != null then
      val raw = SqlNames.table(table)
      if raw != null && raw.nonEmpty then
        binding.value match
          case Some(b) =>
            b.snapshot.findView(raw) match
              case Some(view) =>
                throw ScarletFailure.user(
                  s""""${view.name}" is a view; $verb can only target a base table""",
                )
              case None => ()
          case None => ()

  // --- result shapes ---

  private def countResult(rows: Long): QueryResult =
    QueryResult.Rows(
      DatasetPlans.ofColumns(Vector(WideInput.longs("Count", Array(rows))), 1),
    )

  private def emptyResult(): QueryResult =
    QueryResult.Rows(
      DatasetPlans.ofColumns(
        Vector(WideInput.longs("Count", Array.emptyLongArray)),
        1,
      ),
    )

  // --- target resolution ---

  private def splitName(table: SqlTable, allowSchema: Boolean): (String, Option[Boolean]) =
    if table == null then throw ScarletFailure.user("a table name is required")
    val name = SqlNames.table(table)
    if name == null || name.isEmpty then throw ScarletFailure.user("a table name is required")
    val schema = Option(table.getSchemaName).map(SqlNames.bare).filter(_.nonEmpty)
    val database = Option(table.getDatabaseName).map(SqlNames.bare).filter(_.nonEmpty)
    if database.nonEmpty then
      throw ScarletFailure.unsupported("a database-qualified table name is not supported")
    if !allowSchema && schema.nonEmpty then
      throw ScarletFailure.unsupported("a schema-qualified table name is not supported")
    val namespace = schema.map { part =>
      part.toLowerCase(Locale.ROOT) match
        case "temp" | "temporary" => true
        case "main" => false
        case other => throw ScarletFailure.unsupported(s"a schema named $other is not supported")
    }
    (name, namespace)

  private def key(name: String): String = name.toLowerCase(Locale.ROOT)

  private def callerTable(b: Binding, name: String): Option[Dataset[Row]] =
    b.caller.find((defined, _) => defined.equalsIgnoreCase(name)).map(_._2)

  private def writeTarget(b: Binding, name: String): EngineTable =
    val stored = b.snapshot.find(name)
    callerTable(b, name) match
      case Some(_) =>
        stored match
          case Some(_) => throw ambiguous(name)
          case None =>
            throw ScarletFailure.user(
              s"""table "$name" is caller-supplied and read-only""",
            )
      case None =>
        stored match
          case Some(table: EngineTable) => table
          case Some(view: EngineView) =>
            throw ScarletFailure.user(s""""${view.name}" is a view, not a table""")
          case None =>
            throw ScarletFailure.user(s"""table "$name" does not exist""")

  // --- CREATE TABLE and CTAS ---

  private def createTable(create: CreateTable, tables: Map[String, Dataset[Row]]): QueryResult =
    val activeBinding = active()
    val (name, schemaTemp) = splitName(create.getTable, allowSchema = true)
    if create.isUnlogged then throw ScarletFailure.unsupported("CREATE UNLOGGED TABLE")
    if create.getLikeTable != null then throw ScarletFailure.unsupported("CREATE TABLE ... LIKE")
    if create.getIndexes != null && !create.getIndexes.isEmpty then
      throw ScarletFailure.unsupported("CREATE TABLE with indexes")
    if create.getRowMovement != null then
      throw ScarletFailure.unsupported("CREATE TABLE with row movement")
    val options =
      Option(create.getCreateOptionsStrings).map(_.asScala.toVector).getOrElse(Vector.empty)
    var temporary = schemaTemp.getOrElse(false)
    var optionIndex = 0
    while optionIndex < options.size do
      val token = options(optionIndex).toUpperCase(Locale.ROOT)
      token match
        case "TEMP" | "TEMPORARY" => temporary = true
        case "GLOBAL" | "LOCAL" => ()
        case other => throw ScarletFailure.unsupported(s"CREATE TABLE option $other")
      optionIndex += 1
    val tableOptions =
      Option(create.getTableOptionsStrings).map(_.asScala.toVector).getOrElse(Vector.empty)
    if tableOptions.nonEmpty then
      throw ScarletFailure.unsupported(
        s"CREATE TABLE table option ${tableOptions.head}",
      )
    val namespace =
      if temporary then activeBinding.snapshot.temporary else activeBinding.snapshot.main
    val existing = namespace.get(key(name))
    val exists = existing.isDefined
    def refuseExisting(replacing: Boolean): Unit = existing match
      case Some(view: EngineView) =>
        if replacing then
          throw ScarletFailure.user(
            s"""existing object "$name" is a view; a table cannot replace it""",
          )
        else throw ScarletFailure.user(s"""view "${view.name}" already exists""")
      case Some(_: EngineTable) =>
        if !replacing then throw ScarletFailure.user(s"""table "$name" already exists""")
      case None => ()
    val definitions =
      Option(create.getColumnDefinitions).map(_.asScala.toVector).getOrElse(Vector.empty)
    if create.getSelect != null then
      // DuckDB still checks the source on IF NOT EXISTS when the table already exists.
      val made = sourceColumns(create.getSelect, tables)
      if exists && create.isIfNotExists then emptyResult()
      else
        if exists && !create.isOrReplace then refuseExisting(replacing = false)
        else if exists then refuseExisting(replacing = true)
        val renamed = applyColumnListFull(
          made,
          Option(create.getColumns).map(_.asScala.toVector),
        )
        val columns = renamed._1.map(field => EngineColumn(field, nullable = true, default = None))
        publishWithColumns(activeBinding, name, columns, renamed._3, renamed._5, temporary)
        countResult(made._4.headOption.map(_.length.toLong).getOrElse(0L))
    else
      if definitions.isEmpty then
        throw ScarletFailure.unsupported("CREATE TABLE without a column definition")
      val columns = parseDefinitions(definitions)
      if exists then
        if create.isIfNotExists then emptyResult()
        else if create.isOrReplace then
          refuseExisting(replacing = true)
          val rows = emptyRows(columns)
          publishWithColumns(activeBinding, name, columns, rows, 0L, temporary)
          emptyResult()
        else
          refuseExisting(replacing = false)
          throw ScarletFailure.user(s"""table "$name" already exists""")
      else
        val rows = emptyRows(columns)
        publishWithColumns(activeBinding, name, columns, rows, 0L, temporary)
        emptyResult()

  private def parseDefinitions(
      definitions: Vector[ColumnDefinition],
  ): Vector[EngineColumn] =
    if definitions.exists(d => d == null || d.getColumnName == null) then
      throw ScarletFailure.user("a column definition needs a name")
    val seen = scala.collection.mutable.HashSet.empty[String]
    definitions.map { definition =>
      val raw = SqlNames.bare(definition.getColumnName)
      if raw == null || raw.isEmpty then
        throw ScarletFailure.user("a column name must not be empty")
      val lower = key(raw)
      if !seen.add(lower) then throw ScarletFailure.user(s"""duplicate column name "$raw"""")
      val kind = SqlCast
        .kindOf(definition.getColDataType)
        .getOrElse(
          throw ScarletFailure.unsupported(
            s"column $raw type ${definition.getColDataType} is not supported",
          ),
        )
      val (nullable, default) = parseSpecs(raw, kind, definition.getColumnSpecs)
      EngineColumn(ColumnField(raw, kind), nullable, default)
    }.toVector

  private def parseSpecs(
      column: String,
      kind: ColumnKind,
      specs: java.util.List[String],
  ): (Boolean, Option[Cell]) =
    val tokens = Option(specs).map(_.asScala.toVector).getOrElse(Vector.empty)
    var nullable = true
    var default: Option[Cell] = None
    var at = 0
    while at < tokens.size do
      val token = tokens(at).toUpperCase(Locale.ROOT)
      token match
        case "NULL" =>
          nullable = true
          at += 1
        case "NOT" if at + 1 < tokens.size && tokens(at + 1).equalsIgnoreCase("NULL") =>
          nullable = false
          at += 2
        case "DEFAULT" =>
          if default.nonEmpty then throw ScarletFailure.user(s"column $column has two defaults")
          val start = at + 1
          var stop = start
          while stop < tokens.size &&
            !Set("NOT", "NULL", "PRIMARY", "UNIQUE", "CHECK", "REFERENCES", "COLLATE", "GENERATED")
              .contains(tokens(stop).toUpperCase(Locale.ROOT))
          do stop += 1
          if start >= stop then throw ScarletFailure.unsupported("DEFAULT without an expression")
          val text = tokens.slice(start, stop).mkString(" ")
          val expression = parseExpression(text)
          default = Some(evaluateCast(expression, kind))
          at = stop
        case "PRIMARY" | "UNIQUE" | "CHECK" | "REFERENCES" | "FOREIGN" | "GENERATED" | "COLLATE" |
            "CONSTRAINT" =>
          throw ScarletFailure.unsupported(
            s"column $column constraint ${tokens(at)} is not supported",
          )
        case other =>
          throw ScarletFailure.unsupported(s"column $column option $other is not supported")
    (nullable, default)

  private def parseExpression(text: String): Expression =
    SqlSubstring.parse(s"SELECT $text") match
      case plain: PlainSelect =>
        val items = Option(plain.getSelectItems).map(_.asScala.toVector).getOrElse(Vector.empty)
        items match
          case Vector(one) => one.getExpression
          case _ => throw ScarletFailure.user(s"invalid default or values expression: $text")
      case _ => throw ScarletFailure.user(s"invalid default or values expression: $text")

  // --- source rows for CTAS / INSERT SELECT ---

  private def sourceColumns(
      select: Select,
      tables: Map[String, Dataset[Row]],
  ): (Vector[ColumnField], Vector[String], Dataset[Row], Vector[WideInput], Long) =
    val result = SqlConvert.selectQuery(select, tables)
    result match
      case QueryResult.Rows(rows) =>
        val fields = SqlConvert.fieldsOf(rows)
        val (renamed, namedFields) = uniqueFields(rows, fields)
        val columns = SqlShared.materializedColumns(renamed)
        val length = columns.headOption.map(_.length.toLong).getOrElse(0L)
        val bytes = length * (8L * columns.size + 16L)
        (namedFields, namedFields.map(_.name), renamed, columns, bytes)
      case QueryResult.Value(value, _) =>
        val column = ColumnField("Count", ColumnKind.Int64)
        val cell = value.map(Cell.Int64.apply).getOrElse(Cell.Null)
        val input = WideInput.ofCells(column, Vector(cell))
        val bytes = 8L + 16L
        (
          Vector(column),
          Vector("Count"),
          DatasetPlans.ofColumns(Vector(input), 1),
          Vector(input),
          bytes,
        )

  private def uniqueFields(
      rows: Dataset[Row],
      fields: Vector[ColumnField],
  ): (Dataset[Row], Vector[ColumnField]) =
    val used = scala.collection.mutable.HashSet.empty[String]
    val names = fields.map { field =>
      val base = field.name
      var candidate = base
      var suffix = 1
      while !used.add(key(candidate)) do
        candidate = s"${base}_$suffix"
        suffix += 1
      candidate
    }
    if names.zip(fields).forall((name, field) => name == field.name) then (rows, fields)
    else
      val projected = rows.projectColumns(names.zipWithIndex.map((name, at) => (at, name)))
      (projected, fields.zipWithIndex.map((field, at) => field.copy(name = names(at))))

  private def emptyRows(columns: Vector[EngineColumn]): Dataset[Row] =
    DatasetPlans.ofColumns(
      columns.map(column => WideInput.ofCells(column.field, Vector.empty)),
      1,
    )

  private def applyColumnListFull(
      made: (Vector[ColumnField], Vector[String], Dataset[Row], Vector[WideInput], Long),
      listed: Option[Vector[String]],
  ): (Vector[ColumnField], Vector[String], Dataset[Row], Vector[WideInput], Long) =
    listed match
      case None => made
      case Some(names) =>
        val fields = made._1
        if names.size != fields.size then
          throw ScarletFailure.user(
            s"column count ${names.size} does not match select width ${fields.size}",
          )
        val cleaned = names.map(name => SqlNames.bare(name))
        if cleaned.exists(name => name == null || name.isEmpty) then
          throw ScarletFailure.user("a column name must not be empty")
        if cleaned.map(key).distinct.size != cleaned.size then
          throw ScarletFailure.user("duplicate column names are not supported")
        val renamedFields = fields.zipWithIndex.map((field, at) => field.copy(name = cleaned(at)))
        val rows = made._3
        val projected = rows.projectColumns(cleaned.zipWithIndex.map((name, at) => (at, name)))
        (renamedFields, cleaned, projected, made._4, made._5)

  // --- CREATE VIEW ---

  private def createView(create: CreateView): QueryResult =
    val b = active()
    val (name, schemaTemp) = splitName(create.getView, allowSchema = true)
    if create.isMaterialized then
      throw ScarletFailure.unsupported("CREATE MATERIALIZED VIEW is not supported")
    if create.isSecure then throw ScarletFailure.unsupported("CREATE SECURE VIEW is not supported")
    if create.isWithReadOnly then
      throw ScarletFailure.unsupported("CREATE VIEW WITH READ ONLY is not supported")
    val force = Option(create.getForce).map(_.toString).getOrElse("NONE")
    if force != "NONE" then
      throw ScarletFailure.unsupported(s"CREATE VIEW $force is not supported")
    val refresh = Option(create.getAutoRefresh).map(_.toString).getOrElse("NONE")
    if refresh != "NONE" then
      throw ScarletFailure.unsupported("CREATE VIEW AUTO REFRESH is not supported")
    val extra =
      Option(create.getViewCommentOptions).map(_.asScala.toVector).getOrElse(Vector.empty)
    if extra.nonEmpty then
      throw ScarletFailure.unsupported(s"CREATE VIEW option ${extra.head} is not supported")
    val temporaryOption = Option(create.getTemporary).map(_.toString).getOrElse("NONE")
    var temporary = schemaTemp.getOrElse(false)
    temporaryOption match
      case "TEMP" | "TEMPORARY" => temporary = true
      case "VOLATILE" => throw ScarletFailure.unsupported("CREATE VOLATILE VIEW is not supported")
      case _ => ()
    val aliases = Option(create.getColumnNames).map { list =>
      val raw = list.asScala.toVector.map(column => SqlNames.column(column))
      raw.foreach { column =>
        if column == null || column.isEmpty then
          throw ScarletFailure.user("a column name must not be empty")
      }
      raw
    }
    val select = create.getSelect
    if select == null then throw ScarletFailure.user("a view needs a query")
    val query = select.toString
    val view = new EngineView(name, query, aliases, temporary)
    val snapshot = b.snapshot
    val namespace = if temporary then snapshot.temporary else snapshot.main
    val existing = namespace.get(key(name))
    if existing.isDefined && create.isIfNotExists then emptyResult()
    else
      existing match
        case Some(_: EngineView) if !create.isOrReplace =>
          throw ScarletFailure.user(s"""view "$name" already exists""")
        case Some(_: EngineTable) if create.isOrReplace =>
          throw ScarletFailure.user(
            s"""existing object "$name" is a table; a view cannot replace it""",
          )
        case Some(table: EngineTable) =>
          throw ScarletFailure.user(s"""table "${table.name}" already exists""")
        case _ => ()
      // Bind the definition against the current snapshot (the old view still visible on replace).
      SqlViews.validate(view, snapshot)
      b.catalog.write { current =>
        val main = if temporary then current.main else current.main.updated(key(name), view)
        val temp =
          if temporary then current.temporary.updated(key(name), view) else current.temporary
        (main, temp, ())
      }
      emptyResult()

  private def publishWithColumns(
      b: Binding,
      name: String,
      columns: Vector[EngineColumn],
      rows: Dataset[Row],
      bytes: Long,
      temporary: Boolean,
  ): Unit =
    val table = new EngineTable(name, columns, rows, bytes, temporary)
    b.catalog.write { snapshot =>
      val main = if temporary then snapshot.main else snapshot.main.updated(key(name), table)
      val temp =
        if temporary then snapshot.temporary.updated(key(name), table) else snapshot.temporary
      (main, temp, ())
    }

  // --- INSERT ---

  private def insertRows(insert: Insert, tables: Map[String, Dataset[Row]]): QueryResult =
    val b = active()
    val (name, _) = splitName(insert.getTable, allowSchema = false)
    val target = writeTarget(b, name)
    if insert.isOverwrite then throw ScarletFailure.unsupported("INSERT OVERWRITE")
    if insert.getReturningClause != null then
      throw ScarletFailure.unsupported("INSERT ... RETURNING")
    if insert.isModifierIgnore then throw ScarletFailure.unsupported("INSERT OR IGNORE")
    if insert.getModifierPriority != null then throw ScarletFailure.unsupported("INSERT priority")
    if insert.getDuplicateUpdateSets != null && !insert.getDuplicateUpdateSets.isEmpty then
      throw ScarletFailure.unsupported("INSERT ... ON DUPLICATE KEY UPDATE")
    if insert.getConflictAction != null || insert.getConflictTarget != null then
      throw ScarletFailure.unsupported("INSERT ... ON CONFLICT")
    if insert.getWithItemsList != null && !insert.getWithItemsList.isEmpty then
      throw ScarletFailure.unsupported("WITH before INSERT")
    val provided = insertMapping(target, insertColumns(insert))
    val targets = target.columns.indices.toVector
    def defaults: Vector[Cell] =
      target.columns.map(spec => spec.default.getOrElse(Cell.Null)).toVector
    val rows: Vector[Vector[Cell]] =
      if insert.isOnlyDefaultValues then
        val row = defaults
        target.columns.zip(row).foreach((spec, cell) => checkNotNull(spec, cell))
        Vector(row)
      else if insert.getSelect.isInstanceOf[Values] then
        val values = insert.getSelect.asInstanceOf[Values]
        val raw = Option(values.getExpressions).map(_.asScala.toVector).getOrElse(Vector.empty)
        if raw.isEmpty then throw ScarletFailure.user("VALUES needs at least one row")
        val rowsExpressions: Vector[Vector[Expression]] =
          raw.head match
            case _: ParenthesedExpressionList[?] =>
              raw.map {
                case list: ExpressionList[?] => list.asScala.toVector
                case other => throw ScarletFailure.user(s"invalid VALUES row: $other")
              }
            case _ => Vector(raw)
        rowsExpressions.map { expressions =>
          if expressions.size != provided.size then
            throw ScarletFailure.user(
              s"INSERT has ${expressions.size} values for ${provided.size} columns",
            )
          val row = defaults.toArray
          expressions.zip(provided).foreach { (expression, targetAt) =>
            val spec = target.columns(targetAt)
            row(targetAt) = valueCell(expression, spec)
          }
          targets.map { targetAt =>
            val cell = row(targetAt)
            checkNotNull(target.columns(targetAt), cell)
            cell
          }
        }
      else
        val select = insert.getSelect
        if select == null then throw ScarletFailure.unsupported("INSERT without VALUES or SELECT")
        val sourceRows = sourceDataset(select, tables)
        val sourceFields = SqlConvert.fieldsOf(sourceRows)
        if sourceFields.size != provided.size then
          throw ScarletFailure.user(
            s"INSERT has ${sourceFields.size} select columns for ${provided.size} columns",
          )
        val (renamedRows, namedFields) = uniqueFields(sourceRows, sourceFields)
        val frame0 = SqlConvert.frameOf(renamedRows, namedFields)
        val (castFrame, castOrdinals) =
          provided.zipWithIndex.foldLeft((frame0, Vector.empty[(Int, Int)])) {
            case ((frame, ordinals), (targetAt, sourceAt)) =>
              val cast = new CastExpression()
              cast.setColDataType(dataType(target.columns(targetAt).field.kind))
              cast.setLeftExpression(new Column(namedFields(sourceAt).name))
              val (next, ordinal) = SqlCast.bind(cast, frame)
              (next, ordinals :+ (targetAt -> ordinal))
          }
        castFrame.rows.collect().toVector.map { row =>
          val cells = defaults.toArray
          castOrdinals.foreach { (targetAt, ordinal) =>
            cells(targetAt) = row.cells.lift(ordinal).getOrElse(Cell.Null)
          }
          targets.map { targetAt =>
            val cell = cells(targetAt)
            checkNotNull(target.columns(targetAt), cell)
            cell
          }
        }
    val addedColumns = targets.map { targetAt =>
      val spec = target.columns(targetAt)
      WideInput.ofCells(spec.field, rows.map(_(targetAt)))
    }.toVector
    val added = DatasetPlans.ofColumns(addedColumns, 1)
    val bytes = target.bytes + rows.size.toLong * (8L * target.columns.size + 16L)
    val combined =
      if rows.isEmpty then target.rows
      else if target.bytes == 0L then added
      else
        DatasetPlans(
          TypedSet.union[Row](target.rows.plan, added.plan),
        )
    publishWithColumns(b, target.name, target.columns, combined, bytes, target.temporary)
    countResult(rows.size.toLong)

  /** Target ordinals in provided order; omitted columns take defaults. */
  private def insertMapping(
      target: EngineTable,
      columns: Option[Vector[String]],
  ): Vector[Int] =
    columns match
      case None =>
        (0 until target.columns.size).toVector
      case Some(listed) =>
        val seen = scala.collection.mutable.HashSet.empty[String]
        listed.map { raw =>
          val name = SqlNames.bare(raw)
          val found = target.columns.indexWhere(column => column.field.name.equalsIgnoreCase(name))
          if found < 0 then
            throw ScarletFailure.user(
              s"""column "$name" does not exist in table "${target.name}"""",
            )
          if !seen.add(key(name)) then throw ScarletFailure.user(s"""duplicate column "$name"""")
          found
        }

  private def insertColumns(insert: Insert): Option[Vector[String]] =
    Option(insert.getColumns).map { list =>
      list.asScala.toVector.collect { case column: Column => SqlNames.column(column) }
    }

  private def sourceDataset(
      select: Select,
      tables: Map[String, Dataset[Row]],
  ): Dataset[Row] =
    SqlConvert.selectQuery(select, tables) match
      case QueryResult.Rows(rows) => rows
      case QueryResult.Value(value, _) =>
        val column = ColumnField("Count", ColumnKind.Int64)
        val cell = value.map(Cell.Int64.apply).getOrElse(Cell.Null)
        DatasetPlans.ofColumns(Vector(WideInput.ofCells(column, Vector(cell))), 1)

  private def checkNotNull(spec: EngineColumn, cell: Cell): Unit =
    if !spec.nullable && cell == Cell.Null then
      throw ScarletFailure.user(
        s"""NOT NULL constraint failed: ${spec.field.name}""",
      )

  // --- evaluation helpers ---

  private val dummyTable: Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.ints("__value", Array(0))), 1)

  private def dummyFrame(): SqlConvert.Frame =
    SqlConvert.frameOf(dummyTable, Vector(ColumnField("__value", ColumnKind.Int32)))

  private def isDefault(expression: Expression): Boolean =
    SqlConvert.unwrap(expression) match
      case column: Column if column.getTable == null || column.getTable.getName == null =>
        SqlNames.column(column).equalsIgnoreCase("DEFAULT")
      case _ => false

  private def valueCell(
      expression: Expression,
      spec: EngineColumn,
  ): Cell =
    if isDefault(expression) then spec.default.getOrElse(Cell.Null)
    else evaluateCast(expression, spec.field.kind)

  private def evaluateCast(expression: Expression, kind: ColumnKind): Cell =
    if SqlParams.isNull(expression) || expression.isInstanceOf[NullValue] then Cell.Null
    else
      val frame = dummyFrame()
      val cast = new CastExpression()
      cast.setColDataType(dataType(kind))
      cast.setLeftExpression(expression)
      val (placed, ordinal) = SqlCast.bind(cast, frame)
      placed.rows.collect().headOption match
        case Some(row) => row.cells.lift(ordinal).getOrElse(Cell.Null)
        case None => Cell.Null

  private def dataType(kind: ColumnKind): net.sf.jsqlparser.statement.create.table.ColDataType =
    import net.sf.jsqlparser.statement.create.table.ColDataType
    val name = kind match
      case ColumnKind.Int32 => "INTEGER"
      case ColumnKind.Int64 => "BIGINT"
      case ColumnKind.Float32 => "REAL"
      case ColumnKind.Float64 => "DOUBLE"
      case ColumnKind.Bool => "BOOLEAN"
      case ColumnKind.Utf8 => "VARCHAR"
      case ColumnKind.Date => "DATE"
      case ColumnKind.Timestamp => "TIMESTAMP"
      case ColumnKind.Time => "TIME"
      case ColumnKind.Binary => "BINARY"
      case ColumnKind.Uuid => "UUID"
      case ColumnKind.Decimal(precision, scale) => s"DECIMAL($precision, $scale)"
      case other => throw ScarletFailure.unsupported(s"a column of $other is not supported")
    new ColDataType(name)

  // --- DROP TABLE and DROP VIEW ---

  private def dropRelation(drop: Drop): QueryResult =
    val kind = Option(drop.getType).map(_.toUpperCase(Locale.ROOT)).getOrElse("TABLE")
    kind match
      case "TABLE" => dropTable(drop)
      case "VIEW" => dropView(drop)
      case other => throw ScarletFailure.unsupported(s"DROP $other")

  private def dropParameters(drop: Drop, label: String): Unit =
    val params = Option(drop.getParameters).map(_.asScala.toVector).getOrElse(Vector.empty)
    params.foreach { param =>
      val upper = param.toUpperCase(Locale.ROOT)
      if upper != "CASCADE" && upper != "RESTRICT" then
        throw ScarletFailure.unsupported(s"$label ${params.mkString(" ")}")
    }

  /** The relation a DROP names in its own scope, or in the winning scope when unqualified. */
  private def dropTarget(
      b: Binding,
      name: String,
      schemaTemp: Option[Boolean],
  ): Option[(EngineRelation, Boolean)] =
    val lower = key(name)
    schemaTemp match
      case Some(true) => b.snapshot.temporary.get(lower).map((_, true))
      case Some(false) => b.snapshot.main.get(lower).map((_, false))
      case None =>
        b.snapshot.temporary
          .get(lower)
          .map((_, true))
          .orElse(b.snapshot.main.get(lower).map((_, false)))

  private def removeRelation(b: Binding, name: String, temporary: Boolean): Unit =
    b.catalog.write { snapshot =>
      val main = if temporary then snapshot.main else snapshot.main - key(name)
      val temp = if temporary then snapshot.temporary - key(name) else snapshot.temporary
      (main, temp, ())
    }

  private def dropTable(drop: Drop): QueryResult =
    val b = active()
    if drop.isMaterialized then
      throw ScarletFailure.unsupported("DROP MATERIALIZED is not supported")
    dropParameters(drop, "DROP TABLE")
    val (name, schemaTemp) = splitName(drop.getName, allowSchema = true)
    val hasCaller = callerTable(b, name).nonEmpty
    dropTarget(b, name, schemaTemp) match
      case Some((_: EngineView, _)) =>
        throw ScarletFailure.user(
          s"""existing object "$name" is a view; use DROP VIEW""",
        )
      case Some((_: EngineTable, temporary)) =>
        removeRelation(b, name, temporary)
        emptyResult()
      case None =>
        if hasCaller then
          throw ScarletFailure.user(s"""table "$name" is caller-supplied and read-only""")
        if drop.isIfExists then emptyResult()
        else throw ScarletFailure.user(s"""table "$name" does not exist""")

  private def dropView(drop: Drop): QueryResult =
    val b = active()
    if drop.isMaterialized then
      throw ScarletFailure.unsupported("DROP MATERIALIZED VIEW is not supported")
    dropParameters(drop, "DROP VIEW")
    val (name, schemaTemp) = splitName(drop.getName, allowSchema = true)
    val hasCaller = callerTable(b, name).nonEmpty
    dropTarget(b, name, schemaTemp) match
      case Some((_: EngineTable, _)) =>
        throw ScarletFailure.user(
          s"""existing object "$name" is a table; use DROP TABLE""",
        )
      case Some((_: EngineView, temporary)) =>
        removeRelation(b, name, temporary)
        emptyResult()
      case None =>
        if hasCaller then
          throw ScarletFailure.user(s"""table "$name" is caller-supplied and read-only""")
        if drop.isIfExists then emptyResult()
        else throw ScarletFailure.user(s"""view "$name" does not exist""")
