// Every columnar type is private[scarlet] in source, so the whole package is internal:
// it is exported only to the scarlet modules that read it.
module com.ewoodbury.scarlet.columnar {
  requires com.ewoodbury.scarlet.core;
  requires scala.library;

  exports com.ewoodbury.scarlet.columnar.internal to
      com.ewoodbury.scarlet.execution,
      com.ewoodbury.scarlet.sql;
}
