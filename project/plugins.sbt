addSbtPlugin("ch.epfl.scala" % "sbt-scalafix" % "0.14.10")
addSbtPlugin("org.wartremover" % "sbt-wartremover" % "3.6.3")
addSbtPlugin("org.scalameta" % "sbt-scalafmt" % "2.5.5")
// Binary compatibility for the published modules (assignment 1235). Build-only;
// the check compares against local baseline JARs, never a remote artifact.
addSbtPlugin("com.typesafe" % "sbt-mima-plugin" % "1.2.1")