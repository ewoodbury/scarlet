package com.ewoodbury.scarlet.core.internal

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}

import scala.annotation.publicInBinary

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{WideColumn, WideInput}

/** Internal factories and raw column access for the core package. */
@publicInBinary private[scarlet] object BatchAccess:

  private val ctor: MethodHandle =
    MethodHandles
      .privateLookupIn(classOf[ColumnarBatch], MethodHandles.lookup())
      .findConstructor(
        classOf[ColumnarBatch],
        MethodType.methodType(java.lang.Void.TYPE, classOf[Vector[?]]),
      )

  private val columnHandle: MethodHandle =
    MethodHandles
      .privateLookupIn(classOf[ColumnarBatch], MethodHandles.lookup())
      .findVirtual(
        classOf[ColumnarBatch],
        "column",
        MethodType.methodType(classOf[WideColumn], java.lang.Integer.TYPE),
      )

  def create(buffers: Vector[WideColumn]): ColumnarBatch =
    ctor.invoke(buffers) match
      case found: ColumnarBatch => found
      case _ => throw new IllegalStateException("ColumnarBatch constructor returned another type")

  /**
   * A batch of `inputs` in ordinal order. Repeated names are kept. [[ofInputs]] still requires
   * unique names, because it builds a [[WideColumns]].
   */
  def positional(inputs: Vector[WideInput]): ColumnarBatch =
    create(inputs.map(_.toColumn))

  def ofInputs(inputs: Vector[WideInput]): ColumnarBatch =
    fromColumns(WideColumns(inputs))

  def fromColumns(columns: WideColumns): ColumnarBatch =
    create(columns.columns)

  def fromRows(rows: Vector[Row], schema: Vector[ColumnField]): ColumnarBatch =
    val fields = rows.headOption.map(_.fields).getOrElse(schema)
    if fields.isEmpty then create(Vector.empty)
    else
      val buffers = fields.zipWithIndex.map { (field, ordinal) =>
        val cells = rows.map { row =>
          row.cells
            .lift(ordinal)
            .getOrElse(
              throw new IllegalArgumentException(
                s"column $ordinal outside width ${row.cells.size}",
              ),
            )
        }
        WideInput.ofCells(field, cells).toColumn
      }
      create(buffers)

  def column(batch: ColumnarBatch, ordinal: Int): WideColumn =
    columnHandle.invoke(batch, Integer.valueOf(ordinal)) match
      case found: WideColumn => found
      case _ => throw new IllegalStateException("ColumnarBatch is missing its column")
