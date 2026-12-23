module com.ewoodbury.scarlet.runtime {
  requires com.ewoodbury.scarlet.core;
  requires scala.library;

  exports com.ewoodbury.scarlet.runtime to com.ewoodbury.scarlet.execution;
  exports com.ewoodbury.scarlet.runtime.api to com.ewoodbury.scarlet.execution;
  exports com.ewoodbury.scarlet.runtime.local to com.ewoodbury.scarlet.execution;
}
