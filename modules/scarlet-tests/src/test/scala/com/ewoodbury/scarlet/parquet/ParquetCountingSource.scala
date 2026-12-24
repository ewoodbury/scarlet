package com.ewoodbury.scarlet.parquet

import java.nio.file.Path

import com.ewoodbury.scarlet.core.*
<<<<<<< HEAD
import com.ewoodbury.scarlet.parquet.internal.ParquetReaderInternal
=======
import com.ewoodbury.scarlet.core.internal.BatchCursor
>>>>>>> origin/main

/** Test-only Parquet table source that reports every decoded (row group, leaf) pair. */
object ParquetCountingSource:

  def apply(
      path: Path,
      fields: Vector[ColumnField],
      onDecode: (Int, Int) => Unit,
  ): TableSource =
    new TableSource:
      def schema: Vector[ColumnField] = fields

      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        scan(projection, limit, None)

      override def scan(
          projection: Option[Seq[String]],
          limit: Option[Long],
          predicate: Option[TablePredicate],
      ): ColumnarCursor =
        val names = projection.map(_.toVector)
        val batches = ParquetReaderInternal.openBatches(path, fields, names, predicate, onDecode)
        BatchCursor.fromInputs(batches, limit)
