// com.ewoodbury.scarlet.core holds the public types (QueryOptions, ColumnarBatch, Row, exceptions,
// WideInput, WideColumn). Internal plan, expression, join, window, and array helpers live in
// com.ewoodbury.scarlet.core.internal, exported only to the modules that read them.
module com.ewoodbury.scarlet.core {
  requires transitive scala.library;

  exports com.ewoodbury.scarlet.core;
  exports com.ewoodbury.scarlet.core.internal to
      com.ewoodbury.scarlet.api,
      com.ewoodbury.scarlet.columnar,
      com.ewoodbury.scarlet.execution,
      com.ewoodbury.scarlet.io,
      com.ewoodbury.scarlet.parquet,
      com.ewoodbury.scarlet.runtime,
      com.ewoodbury.scarlet.sql;
}
