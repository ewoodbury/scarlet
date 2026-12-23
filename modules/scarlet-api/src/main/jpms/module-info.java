// DatasetService loads the execution module through this service: execution provides it and
// requires api, so the edge stays one-way. The internal package is exported only to execution.
module com.ewoodbury.scarlet.api {
  requires transitive com.ewoodbury.scarlet.core;
  requires transitive scala.library;

  exports com.ewoodbury.scarlet.api;
  exports com.ewoodbury.scarlet.javaapi;
  exports com.ewoodbury.scarlet.api.internal to com.ewoodbury.scarlet.execution;

  uses com.ewoodbury.scarlet.api.internal.ExecutionModuleSpi;
}
