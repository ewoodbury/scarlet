package com.ewoodbury.scarlet.arrow.internal

import java.nio.file.{Files, Path}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, Row}

/** The shared driver behind [[com.ewoodbury.scarlet.arrow.ArrowReader]]. */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.IterableOps",
    "org.wartremover.warts.Var",
  ),
)
private[arrow] object ArrowReaderInternal:

  /** Reads one file's bytes; the internal API materializes whole files. */
  def open(path: Path): Array[Byte] =
    try Files.readAllBytes(path)
    catch case _: java.io.IOException => throw new ArrowFailure(s"cannot read Arrow file $path")

  /** The schema declared by the first Schema message. */
  def schemaOf(bytes: Array[Byte]): Vector[ArrowField] =
    ArrowMessages
      .iterate(bytes)
      .collectFirst { case SchemaMessage(fields, _) => fields }
      .getOrElse(throw new ArrowFailure("Arrow file has no Schema message"))

  /** Maps an Arrow field to a Scarlet column kind, refusing unsupported types by name. */
  def kindOf(field: ArrowField): ColumnKind =
    field.typ match
      case ArrowType.Int(32, true) => ColumnKind.Int32
      case ArrowType.Int(64, true) => ColumnKind.Int64
      case ArrowType.FloatingPoint(1) => ColumnKind.Float32
      case ArrowType.FloatingPoint(2) => ColumnKind.Float64
      case ArrowType.Bool => ColumnKind.Bool
      case ArrowType.Utf8 | ArrowType.LargeUtf8 => ColumnKind.Utf8
      case ArrowType.Binary | ArrowType.LargeBinary => ColumnKind.Binary
      case ArrowType.Date(0) => ColumnKind.Date
      case ArrowType.Date(1) => ColumnKind.Date
      case ArrowType.Timestamp(_, None) => ColumnKind.Timestamp
      case ArrowType.Time(_, _) => ColumnKind.Time
      case ArrowType.Decimal(precision, scale, 128) if precision <= 18 =>
        ColumnKind.Decimal(precision, scale)
      case ArrowType.FixedSizeBinary(16) => ColumnKind.Uuid
      case ArrowType.Null => ColumnKind.Binary
      case other =>
        throw new ArrowRefused(
          s"Arrow type ${other.label} for column ${field.name} is not supported",
        )

  /** Checks a declared schema positionally against the file's fields. */
  def validate(fields: Vector[ArrowField], schema: Vector[ColumnField]): Unit =
    if fields.length != schema.length then
      throw new ArrowFailure(
        s"Arrow file has ${fields.length} columns, declared schema has ${schema.length}",
      )
    fields.zip(schema).foreach { (field, declared) =>
      if field.name != declared.name then
        throw new ArrowFailure(
          s"Arrow column ${field.name} does not match declared column ${declared.name}",
        )
      val actual = kindOf(field)
      if actual != declared.kind then
        throw new ArrowFailure(
          s"Arrow column ${field.name} is ${actual}, declared ${declared.kind}",
        )
    }

  /** The row batches, one per record batch, decoded against the declared schema. */
  def rowBatches(bytes: Array[Byte], schema: Vector[ColumnField]): Vector[Vector[WideInput]] =
    val fields = schemaOf(bytes)
    validate(fields, schema)
    val dictionaries = scala.collection.mutable.Map.empty[Long, ArrowBatchDecode.Decoded]
    val out = scala.collection.mutable.ArrayBuffer.empty[Vector[WideInput]]
    ArrowMessages.iterate(bytes).foreach {
      case SchemaMessage(_, _) => ()
      case DictionaryMessage(id, batch, delta, body) =>
        if delta then throw new ArrowRefused("delta dictionary batches are not supported")
        val valueField = fields
          .find(_.dictionary.exists(_.id == id))
          .getOrElse(
            throw new ArrowFailure(s"Arrow dictionary $id does not belong to any schema field"),
          )
        dictionaries.update(id, ArrowBatchDecode.decodeDictionaryEntries(valueField, batch, body))
      case BatchMessage(batch, body) =>
        out += ArrowBatchDecode.decode(fields, dictionaries.toMap, batch, body)
    }
    out.toVector

  /** Materializes the whole file as one dataset, one partition. */
  def read(path: Path, schema: Vector[ColumnField]): Dataset[Row] =
    val batches = rowBatches(open(path), schema)
    if batches.isEmpty then throw new ArrowFailure("Arrow file has no record batches")
    batches.map(batch => DatasetPlans.ofColumns(batch, 1)).reduceLeft(_.union(_))
