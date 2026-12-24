// Public Sql types stay in com.ewoodbury.scarlet.sql. Parser, converter, and expression internals
// live in com.ewoodbury.scarlet.sql.internal and are not exported.
module com.ewoodbury.scarlet.sql {
  requires transitive com.ewoodbury.scarlet.api;
  requires com.ewoodbury.scarlet.columnar;
  requires net.sf.jsqlparser;
  requires transitive scala.library;

  exports com.ewoodbury.scarlet.sql;
  exports com.ewoodbury.scarlet.javaapi.sql;
}
