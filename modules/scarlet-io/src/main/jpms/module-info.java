// Public readers stay in com.ewoodbury.scarlet.io. Internal builders and codecs live in
// com.ewoodbury.scarlet.io.internal and javaapi.io.internal, which are not exported.
module com.ewoodbury.scarlet.io {
  requires transitive com.ewoodbury.scarlet.api;
  requires com.ewoodbury.scarlet.core;
  requires java.sql;
  requires transitive scala.library;

  exports com.ewoodbury.scarlet.io;
  exports com.ewoodbury.scarlet.javaapi.io;
}
