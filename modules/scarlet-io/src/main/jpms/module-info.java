// Public readers and internal builders share com.ewoodbury.scarlet.io.
module com.ewoodbury.scarlet.io {
  requires transitive com.ewoodbury.scarlet.api;
  requires com.ewoodbury.scarlet.core;
  requires java.sql;
  requires transitive scala.library;

  exports com.ewoodbury.scarlet.io;
  exports com.ewoodbury.scarlet.javaapi.io;
}
