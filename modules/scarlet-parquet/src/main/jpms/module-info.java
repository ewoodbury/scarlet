// Public reader and writer types stay in com.ewoodbury.scarlet.parquet. Decode internals live in
// com.ewoodbury.scarlet.parquet.internal, exported only to execution for footer aggregates.
module com.ewoodbury.scarlet.parquet {
  requires transitive com.ewoodbury.scarlet.api;
  requires com.ewoodbury.scarlet.core;
  requires aircompressor;
  requires transitive scala.library;

  exports com.ewoodbury.scarlet.parquet;
  exports com.ewoodbury.scarlet.javaapi.parquet;
  exports com.ewoodbury.scarlet.parquet.internal to com.ewoodbury.scarlet.execution;
}
