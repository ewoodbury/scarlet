// DatasetService loads com.ewoodbury.scarlet.execution.ExecutionModuleInit by Class.forName.
// execution already requires this module, so this module cannot require it back. Classpath
// callers still resolve that class. A module-path caller does not, until the loader moves.
module com.ewoodbury.scarlet.api {
  requires transitive com.ewoodbury.scarlet.core;
  requires transitive scala.library;

  exports com.ewoodbury.scarlet.api;
  exports com.ewoodbury.scarlet.javaapi;
}
