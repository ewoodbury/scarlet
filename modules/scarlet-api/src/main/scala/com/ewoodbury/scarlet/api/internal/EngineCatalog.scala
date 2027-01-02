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

/** One immutable table snapshot. */
private[scarlet] final class EngineTable(
    val name: String,
    val columns: Vector[EngineColumn],
    val rows: Dataset[Row],
    val bytes: Long,
    val temporary: Boolean,
):
  def fields: Vector[ColumnField] = columns.map(_.field)

/** A consistent view of the catalog at one version. */
private[scarlet] final case class EngineSnapshot(
    version: Long,
    main: Map[String, EngineTable],
    temporary: Map[String, EngineTable],
):

  private def key(name: String): String = name.toLowerCase(java.util.Locale.ROOT)

  /** Temporary shadows main. */
  def find(name: String): Option[EngineTable] =
    temporary.get(key(name)).orElse(main.get(key(name)))

  def has(name: String): Boolean = find(name).isDefined

  /** Every table name, lowercase, including shadowed main tables. */
  def names: Vector[String] =
    (main.keySet ++ temporary.keySet).toVector.sorted

/**
 * Session-scoped in-memory tables for one [[com.ewoodbury.scarlet.api.ScarletEngine]].
 *
 * A snapshot holds immutable table definitions and datasets. Writes are serialized by the catalog
 * lock, compute their replacement before publishing, and bump the version only on success. Closing
 * the owning engine waits for any write in progress and releases every table.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class EngineCatalog:

  private val lock = new Object
  private var version = 0L
  private var main = Map.empty[String, EngineTable]
  private var temporary = Map.empty[String, EngineTable]
  private var closed = false

  private def open(): Unit =
    if closed then
      throw ScarletFailure.user("this ScarletEngine is closed; a table statement cannot run")

  /** The current version without taking a table snapshot. */
  def currentVersion: Long = lock.synchronized {
    open()
    version
  }

  /** Captures one immutable snapshot for binding a statement. */
  def snapshot(): EngineSnapshot = lock.synchronized {
    open()
    EngineSnapshot(version, main, temporary)
  }

  /** Runs a write while holding the catalog lock; returns the new tables and result. */
  def write[A](
      body: EngineSnapshot => (Map[String, EngineTable], Map[String, EngineTable], A),
  ): A = lock.synchronized {
    open()
    val snap = EngineSnapshot(version, main, temporary)
    val (nextMain, nextTemp, result) = body(snap)
    val held = nextMain.valuesIterator.map(_.bytes).sum + nextTemp.valuesIterator.map(_.bytes).sum
    val limit = QueryOptions.current.memoryLimitBytes.getOrElse(MemoryLimit.configured)
    if held > limit then throw new MemoryLimitExceededException(limit, held)
    main = nextMain
    temporary = nextTemp
    version += 1
    result
  }

  /** The committed table maps; used by the enclosing write lock. */
  private[scarlet] def committed: (Map[String, EngineTable], Map[String, EngineTable]) =
    lock.synchronized((main, temporary))

  /** Releases all tables and refuses later statements. Waits for a write in progress. */
  def close(): Unit = lock.synchronized {
    if !closed then
      closed = true
      main = Map.empty
      temporary = Map.empty
      version += 1
  }
