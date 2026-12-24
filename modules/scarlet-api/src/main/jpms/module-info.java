// DatasetService loads the execution module through this service: execution provides it and
// requires api, so the edge stays one-way. The internal package holds the Dataset/Column plan
// holders and is exported only to the modules that call them.
module com.ewoodbury.scarlet.api {
  requires transitive com.ewoodbury.scarlet.core;
  requires transitive scala.library;

  exports com.ewoodbury.scarlet.api;
  exports com.ewoodbury.scarlet.javaapi;
  exports com.ewoodbury.scarlet.javaapi.internal to
      com.ewoodbury.scarlet.io,
      com.ewoodbury.scarlet.parquet,
      com.ewoodbury.scarlet.sql;
  exports com.ewoodbury.scarlet.api.internal to
      com.ewoodbury.scarlet.execution,
      com.ewoodbury.scarlet.io,
      com.ewoodbury.scarlet.parquet,
      com.ewoodbury.scarlet.sql;

  uses com.ewoodbury.scarlet.api.internal.ExecutionModuleSpi;
}
