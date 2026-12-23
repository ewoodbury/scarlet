module com.ewoodbury.scarlet.columnar {
  requires com.ewoodbury.scarlet.core;
  requires scala.library;

  exports com.ewoodbury.scarlet.columnar to
      com.ewoodbury.scarlet.execution,
      com.ewoodbury.scarlet.sql;
}
