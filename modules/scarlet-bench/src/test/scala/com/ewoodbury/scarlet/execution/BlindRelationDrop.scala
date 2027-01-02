package com.ewoodbury.scarlet.execution

import java.sql.DriverManager

/**
 * The blind part and the TPC-H part share one connection. TPC-H leaves `customer` as a view, and
 * `dbgen` leaves it as a table. DuckDB rejects dropping the wrong kind. This main checks both.
 */
object BlindRelationDrop:

  def main(args: Array[String]): Unit =
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      DuckDbProfile.execute(connection, "CREATE VIEW customer AS SELECT 1 AS id")
      BlindPart.dropRelation(connection, "customer")
      requireAbsent(connection, "customer")
      DuckDbProfile.execute(connection, "CREATE TABLE customer(id INTEGER)")
      BlindPart.dropRelation(connection, "customer")
      requireAbsent(connection, "customer")
      BlindPart.dropRelation(connection, "customer")
      requireAbsent(connection, "customer")
      println("BLIND_DROP pass")
    finally connection.close()

  private def requireAbsent(connection: java.sql.Connection, name: String): Unit =
    val present = DuckDbProfile.duckRows(
      connection,
      "SELECT table_type FROM information_schema.tables " +
        s"WHERE table_schema = 'main' AND table_name = '$name'",
    )
    if present.nonEmpty then
      throw new IllegalStateException(s"$name still present as ${present.mkString(",")}")
