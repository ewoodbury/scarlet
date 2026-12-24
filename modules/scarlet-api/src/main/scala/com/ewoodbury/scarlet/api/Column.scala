package com.ewoodbury.scarlet.api

import java.lang.invoke.MethodHandles

import scala.annotation.static

import com.ewoodbury.scarlet.api.internal.ColumnHandles
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/** One named column of a [[Table]]. Copying factories copy the caller's arrays. */
final class Column private (private val input: WideInput):
  def name: String =
    val linked = Column.ready
    if linked then input.name
    else
      val created = Column.make(input)
      Column.read(created).name

object Column:
  /** Installed from this class so the JVM constructor and input stay private. */
  @static private def make(input: WideInput): Column = new Column(input)

  @static private def read(column: Column): WideInput = column.input

  @static private val ready: Boolean =
    val lookup = MethodHandles.lookup()
    ColumnHook.install(lookup)
    ColumnHandles.install(lookup)
    true

  def int32(name: String, values: Array[Int]): Column =
    ColumnBridge.make(WideInput.ints(name, values))

  def nullableInt32(name: String, values: Array[Int], present: Array[Boolean]): Column =
    ColumnBridge.make(WideInput.nullableInts(name, values, present))

  def int64(name: String, values: Array[Long]): Column =
    ColumnBridge.make(WideInput.longs(name, values))

  def nullableInt64(name: String, values: Array[Long], present: Array[Boolean]): Column =
    ColumnBridge.make(WideInput.nullableLongs(name, values, present))

  def float64(name: String, values: Array[Double]): Column =
    ColumnBridge.make(WideInput.doubles(name, values))

  def nullableFloat64(name: String, values: Array[Double], present: Array[Boolean]): Column =
    ColumnBridge.make(WideInput.nullableDoubles(name, values, present))

  def float32(name: String, values: Array[Float]): Column =
    ColumnBridge.make(WideInput.floats(name, values))

  def nullableFloat32(name: String, values: Array[Float], present: Array[Boolean]): Column =
    ColumnBridge.make(WideInput.nullableFloats(name, values, present))

  def bool(name: String, values: Array[Boolean]): Column =
    ColumnBridge.make(WideInput.bools(name, values))

  def nullableBool(name: String, values: Array[Boolean], present: Array[Boolean]): Column =
    ColumnBridge.make(WideInput.nullableBools(name, values, present))

  def utf8(name: String, values: Array[String]): Column =
    ColumnBridge.make(WideInput.strings(name, values))

  def nullableUtf8(name: String, values: Array[String], present: Array[Boolean]): Column =
    ColumnBridge.make(WideInput.nullableStrings(name, values, present))

  def decimal(name: String, precision: Int, scale: Int, values: Array[Long]): Column =
    ColumnBridge.make(WideInput.decimals(name, precision, scale, values))

  def nullableDecimal(
      name: String,
      precision: Int,
      scale: Int,
      values: Array[Long],
      present: Array[Boolean],
  ): Column =
    ColumnBridge.make(WideInput.nullableDecimals(name, precision, scale, values, present))

  def date(name: String, values: Array[Int]): Column =
    ColumnBridge.make(WideInput.dates(name, values))

  def nullableDate(name: String, values: Array[Int], present: Array[Boolean]): Column =
    ColumnBridge.make(WideInput.nullableDates(name, values, present))

  def timestamp(name: String, values: Array[Long]): Column =
    ColumnBridge.make(WideInput.timestamps(name, values))

  def nullableTimestamp(name: String, values: Array[Long], present: Array[Boolean]): Column =
    ColumnBridge.make(WideInput.nullableTimestamps(name, values, present))

  def time(name: String, values: Array[Long]): Column =
    ColumnBridge.make(WideInput.times(name, values))

  def nullableTime(name: String, values: Array[Long], present: Array[Boolean]): Column =
    ColumnBridge.make(WideInput.nullableTimes(name, values, present))

  def binary(name: String, values: Array[BinaryBytes]): Column =
    ColumnBridge.make(WideInput.binaries(name, values))

  def nullableBinary(
      name: String,
      values: Array[BinaryBytes],
      present: Array[Boolean],
  ): Column =
    ColumnBridge.make(WideInput.nullableBinaries(name, values, present))

  def uuid(name: String, msbs: Array[Long], lsbs: Array[Long]): Column =
    ColumnBridge.make(WideInput.uuids(name, msbs, lsbs))

  def nullableUuid(
      name: String,
      msbs: Array[Long],
      lsbs: Array[Long],
      present: Array[Boolean],
  ): Column =
    ColumnBridge.make(WideInput.nullableUuids(name, msbs, lsbs, present))

  /**
   * One batch whose columns are `columns`, in order. Copying factories copy the caller's arrays.
   */
  def batch(columns: Vector[Column]): ColumnarBatch =
    ColumnarBatch.ofInputs(columns.map(column => ColumnBridge.input(column)))
