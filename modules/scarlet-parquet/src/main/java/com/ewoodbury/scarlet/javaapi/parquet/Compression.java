package com.ewoodbury.scarlet.javaapi.parquet;

/** Page compression for {@code Parquet.write}. */
public enum Compression {
    Uncompressed,
    Snappy,
    Zstd
}
