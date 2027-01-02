// Public reader types stay in com.ewoodbury.scarlet.arrow. Decode internals live in
// com.ewoodbury.scarlet.arrow.internal.
module com.ewoodbury.scarlet.arrow {
  requires transitive com.ewoodbury.scarlet.api;
  requires com.ewoodbury.scarlet.core;
  requires transitive scala.library;

  exports com.ewoodbury.scarlet.arrow;
  exports com.ewoodbury.scarlet.arrow.internal to com.ewoodbury.scarlet.execution;
}
