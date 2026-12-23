// com.ewoodbury.scarlet.core holds the public types (EngineConfig, QueryOptions, ColumnarBatch,
// Row, exceptions) and the internal plan types (Plan, Rel, Expr, WideInput) in one package.
// JPMS exports a package, not a type, and this assignment does not move types. The package is
// exported because public signatures in scarlet-api name these types.
module com.ewoodbury.scarlet.core {
  requires transitive scala.library;

  exports com.ewoodbury.scarlet.core;
}
