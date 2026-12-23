// Public Sql types and the SQL internals share com.ewoodbury.scarlet.sql. Exporting the
// package is required for the public types. Moving the internals is out of scope here.
module com.ewoodbury.scarlet.sql {
  requires transitive com.ewoodbury.scarlet.api;
  requires com.ewoodbury.scarlet.columnar;
  requires net.sf.jsqlparser;
  requires transitive scala.library;

  exports com.ewoodbury.scarlet.sql;
  exports com.ewoodbury.scarlet.javaapi.sql;
}
