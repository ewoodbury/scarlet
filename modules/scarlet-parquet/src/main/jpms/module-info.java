// Public reader and writer types and the decode internals share com.ewoodbury.scarlet.parquet.
module com.ewoodbury.scarlet.parquet {
  requires transitive com.ewoodbury.scarlet.api;
  requires com.ewoodbury.scarlet.core;
  requires aircompressor;
  requires transitive scala.library;

  exports com.ewoodbury.scarlet.parquet;
  exports com.ewoodbury.scarlet.javaapi.parquet;
}
