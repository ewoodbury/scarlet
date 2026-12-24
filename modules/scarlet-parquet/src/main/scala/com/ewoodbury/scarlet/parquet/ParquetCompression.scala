package com.ewoodbury.scarlet.parquet

import com.ewoodbury.scarlet.parquet.internal.ParquetFormat

/**
 * Page compression codec for [[ParquetWriter]]. The default writer entry points use
 * [[ParquetCompression.Uncompressed]]. Snappy and Zstd pages use the pure-Java aircompressor
 * codecs and follow the Parquet raw-block Snappy and single-frame Zstd contracts.
 */
enum ParquetCompression:
  case Uncompressed, Snappy, Zstd

  private[parquet] def codecId: Int = this match
    case Uncompressed => ParquetFormat.Uncompressed
    case Snappy => ParquetFormat.Snappy
    case Zstd => ParquetFormat.Zstd
