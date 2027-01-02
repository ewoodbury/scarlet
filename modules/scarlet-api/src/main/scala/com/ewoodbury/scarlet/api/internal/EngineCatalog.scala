package com.ewoodbury.scarlet.api.internal

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.internal.{MemoryLimit, ScarletFailure}
import com.ewoodbury.scarlet.core.{
  Cell,
  ColumnField,
  MemoryLimitExceededException,
  QueryOptions,
  Row,
}

/** One stored column: its immutable kind, nullability, and constant default. */
private[scarlet] final case class EngineColumn(
    field: ColumnField,
    nullable: Boolean,
    default: Option[Cell],
)

/** A relation in the engine catalog: an in-memory table or a stored view definition. */
private[scarlet] sealed trait EngineRelation:
  def name: String
  def temporary: Boolean

/** One immutable table snapshot. */
private[scarlet] final class EngineTable(
    val name: String,
    val columns: Vector[EngineColumn],
    val rows: Dataset[Row],
    val bytes: Long,
    val temporary: Boolean,
) extends EngineRelation:
  def fields: Vector[ColumnField] = columns.map(_.field)

/**
 * One view: its name, the SQL text of its select, and an optional column-name list. No rows are
 * stored; reading the view binds the query against the catalog snapshot then in force.
 */
private[scarlet] final class EngineView(
    val name: String,
    val query: String,
    val columns: Option[Vector[String]],
    val temporary: Boolean,
) extends EngineRelation

/** A consistent view of the catalog at one version. */
private[scarlet] final case class EngineSnapshot(
    version: Long,
    main: Map[String, EngineRelation],
    temporary: Map[String, EngineRelation],
):

  private def key(name: String): String = name.toLowerCase(java.util.Locale.ROOT)

  /** Temporary shadows main. A table and a view share one namespace in either scope. */
  def find(name: String): Option[EngineRelation] =
    temporary.get(key(name)).orElse(main.get(key(name)))

  def has(name: String): Boolean = find(name).isDefined

  def findTable(name: String): Option[EngineTable] = find(name) match
    case Some(table: EngineTable) => Some(table)
    case _ => None

  def findView(name: String): Option[EngineView] = find(name) match
    case Some(view: EngineView) => Some(view)
    case _ => None

  /** Every relation name, lowercase, including shadowed main relations. */
  def names: Vector[String] =
    (main.keySet ++ temporary.keySet).toVector.sorted

  /** Visible catalog tables by lowercase name; a winning view hides a same-named table. */
  def tables: Map[String, Dataset[Row]] =
    names.flatMap { name =>
      find(name) match
        case Some(table: EngineTable) => Some(name -> table.rows)
        case _ => None
    }.toMap

/**
 * Session-scoped in-memory tables and views for one [[com.ewoodbury.scarlet.api.ScarletEngine]].
 *
 * A snapshot holds immutable table definitions, view definitions and datasets. Writes are
 * serialized by the catalog lock, compute their replacement before publishing, and bump the
 * version only on success. Closing the owning engine waits for any write in progress and releases
 * every relation.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class EngineCatalog:

  private val lock = new Object
  private var version = 0L
  private var main = Map.empty[String, EngineRelation]
  private var temporary = Map.empty[String, EngineRelation]
  private var closed = false

  private def open(): Unit =
    if closed then
      throw ScarletFailure.user(
        "this ScarletEngine is closed; a table or view statement cannot run",
      )

  /** The current version without taking a catalog snapshot. */
  def currentVersion: Long = lock.synchronized {
    open()
    version
  }

  /** Captures one immutable snapshot for binding a statement. */
  def snapshot(): EngineSnapshot = lock.synchronized {
    open()
    EngineSnapshot(version, main, temporary)
  }

  /** Runs a write while holding the catalog lock; returns the new relations and result. */
  def write[A](
      body: EngineSnapshot => (Map[String, EngineRelation], Map[String, EngineRelation], A),
  ): A = lock.synchronized {
    open()
    val snap = EngineSnapshot(version, main, temporary)
    val (nextMain, nextTemp, result) = body(snap)
    val held = nextMain.valuesIterator.collect { case table: EngineTable => table.bytes }.sum +
      nextTemp.valuesIterator.collect { case table: EngineTable => table.bytes }.sum
    val limit = QueryOptions.current.memoryLimitBytes.getOrElse(MemoryLimit.configured)
    if held > limit then throw new MemoryLimitExceededException(limit, held)
    main = nextMain
    temporary = nextTemp
    version += 1
    result
  }

  /** The committed relation maps; used by the enclosing write lock. */
  private[scarlet] def committed: (Map[String, EngineRelation], Map[String, EngineRelation]) =
    lock.synchronized((main, temporary))

  /** Releases all relations and refuses later statements. Waits for a write in progress. */
  def close(): Unit = lock.synchronized {
    if !closed then
      closed = true
      main = Map.empty
      temporary = Map.empty
      version += 1
  }
