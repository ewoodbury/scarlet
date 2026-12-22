package com.ewoodbury.scarlet.javaapi

import java.lang.invoke.MethodHandles

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Column names and kinds for a Java host, in ordinal order. Build one with `Columns.builder`.
 * Readers and a [[TableSource]] take a `Columns` value instead of a Scala schema.
 */
final class Columns private[javaapi] (private val fields: Vector[ColumnField]):

  /** The number of columns. */
  def size(): Int = fields.length

  /** The column names, in build order. */
  def names(): Array[String] = fields.map(_.name).toArray

/** Builds a [[Columns]] value one column at a time. Names must be unique and non-empty. */
object Columns:

  /**
   * Internal bridge for javaapi subpackages. A Scala read of `fields` from this companion would
   * emit a public accessor, so this uses a `MethodHandles` getter.
   */
  private[javaapi] object Access:
    private val fieldsGetter =
      val lookup = MethodHandles.privateLookupIn(classOf[Columns], MethodHandles.lookup())
      lookup.findGetter(classOf[Columns], "fields", classOf[Vector[?]])

    def fields(columns: Columns): Vector[ColumnField] =
      fieldsGetter.invoke(columns) match
        case found: Vector[ColumnField] @unchecked => found
        case _ => throw new IllegalStateException("a Columns is missing its schema")

  /** Starts an empty builder. */
  def builder(): Builder = new Builder(Vector.empty)

  /** Collects columns and builds the schema. Building runs nothing. */
  final class Builder private[javaapi] (fields: Vector[ColumnField]):

    /** Adds an `Int32` column named `name`. */
    def int32(name: String): Builder = add(name, ColumnKind.Int32)

    /** Adds an `Int64` column named `name`. */
    def int64(name: String): Builder = add(name, ColumnKind.Int64)

    /** Adds a `Float64` column named `name`. */
    def float64(name: String): Builder = add(name, ColumnKind.Float64)

    /** Adds a `Float32` column named `name`. */
    def float32(name: String): Builder = add(name, ColumnKind.Float32)

    /** Adds a `Bool` column named `name`. */
    def bool(name: String): Builder = add(name, ColumnKind.Bool)

    /** Adds a `Utf8` column named `name`. */
    def utf8(name: String): Builder = add(name, ColumnKind.Utf8)

    /** Adds a `Decimal(precision, scale)` column named `name`. */
    def decimal(name: String, precision: Int, scale: Int): Builder =
      add(name, ColumnKind.Decimal(precision, scale))

    /** Adds a `Date` column named `name` (days since 1970-01-01). */
    def date(name: String): Builder = add(name, ColumnKind.Date)

    /** Adds a `Timestamp` column named `name` (microseconds since 1970-01-01T00:00:00). */
    def timestamp(name: String): Builder = add(name, ColumnKind.Timestamp)

    /** Adds a `Time` column named `name` (microseconds since midnight). */
    def time(name: String): Builder = add(name, ColumnKind.Time)

    /** Adds a `Binary` column named `name`. */
    def binary(name: String): Builder = add(name, ColumnKind.Binary)

    /** Adds a `Uuid` column named `name`. */
    def uuid(name: String): Builder = add(name, ColumnKind.Uuid)

    /** Builds the schema. Requires at least one column. */
    def build(): Columns =
      require(fields.nonEmpty, "a schema needs at least one column")
      new Columns(fields)

    private def add(name: String, kind: ColumnKind): Builder =
      require(name.nonEmpty, "a column name must not be empty")
      if fields.exists(_.name == name) then
        throw new IllegalArgumentException(s"column $name is repeated")
      new Builder(fields :+ ColumnField(name, kind))
