package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Owned wide inputs over a scan batch's columns. A cursor yields each batch once and the wide path
 * never writes a value or presence array, so the scan partition can keep the batch's arrays
 * instead of cloning them again when it aligns the batch to the source schema.
 */
private[execution] object ScanInputs:

  def owned(field: ColumnField, batch: ColumnarBatch, ordinal: Int): Option[WideInput] =
    if batch.fields.lift(ordinal).exists(_.kind == field.kind) then
      BatchAccess.column(batch, ordinal) match
        case source: WideInt32
            if source.length == batch.length && source.present.length == batch.length =>
          Some(WideInput.ownedNullableInts(field.name, source.values, source.present))
        case source: WideInt64
            if source.length == batch.length && source.present.length == batch.length =>
          field.kind match
            case ColumnKind.Decimal(precision, scale) =>
              // The batch's values were validated when they entered the engine; re-wrapping
              // them here must not rescan every value against the precision again.
              Some(
                WideInput.trustedNullableDecimals(
                  field.name,
                  precision,
                  scale,
                  source.values,
                  source.present,
                ),
              )
            case _ =>
              Some(WideInput.ownedNullableLongs(field.name, source.values, source.present))
        case source: WideFloat64
            if source.length == batch.length && source.present.length == batch.length =>
          Some(WideInput.ownedNullableDoubles(field.name, source.values, source.present))
        case source: WideFloat32
            if source.length == batch.length && source.present.length == batch.length =>
          Some(WideInput.ownedNullableFloats(field.name, source.values, source.present))
        case source: WideBool
            if source.length == batch.length && source.present.length == batch.length =>
          Some(WideInput.ownedNullableBools(field.name, source.values, source.present))
        case source: WideUtf8
            if source.length == batch.length && source.present.length == batch.length =>
          source.coded match
            case Some(view) if source.held.length != source.length =>
              Some(
                WideInput.codedText(
                  field.name,
                  view,
                  source.held,
                  source.present,
                  source.fullyPresent,
                ),
              )
            case coded =>
              Some(
                WideInput.ownedCodedStrings(
                  field.name,
                  source.values,
                  source.present,
                  coded,
                  source.fullyPresent,
                  source.textBytes,
                ),
              )
        case _ => None
    else None
