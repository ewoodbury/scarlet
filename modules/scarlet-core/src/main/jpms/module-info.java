// com.ewoodbury.scarlet.core holds the public types (QueryOptions, ColumnarBatch, Row, exceptions)
// and the internal plan types (Plan, Rel, Expr, WideInput) in one package. The internal access
// objects (EngineConfig, BatchAccess, QueryOptionsAccess, SpillCaps, WorkerLocals) live in
// com.ewoodbury.scarlet.core.internal, exported only to the modules that read them.
module com.ewoodbury.scarlet.core {
  requires transitive scala.library;

  exports com.ewoodbury.scarlet.core;
  exports com.ewoodbury.scarlet.core.internal to
      com.ewoodbury.scarlet.api,
      com.ewoodbury.scarlet.columnar,
      com.ewoodbury.scarlet.execution,
      com.ewoodbury.scarlet.runtime,
      com.ewoodbury.scarlet.sql;
}
