package com.ewoodbury.scarlet.javaapi.io

import com.ewoodbury.scarlet.io.Jdbc as ScalaJdbc
import com.ewoodbury.scarlet.javaapi.TableSource
import com.ewoodbury.scarlet.javaapi.io.internal.ResultSetSource

/**
 * JDBC for Java hosts: a [[com.ewoodbury.scarlet.javaapi.TableSource]] over an open
 * `java.sql.ResultSet`, so `Table.from(Jdbc.source(rs))` reads the result set lazily. It takes
 * ownership of the result set and closes it when the scan completes, stops early, or fails. The
 * result set is forward-only, so the source scans once.
 *
 * The schema and value mapping follow [[com.ewoodbury.scarlet.io.Jdbc]]: every supported JDBC type
 * maps to its Scarlet column kind, SQL NULL is a null cell, projection reads only the projected
 * columns, and `limit` stops pulling at that row count.
 */
object Jdbc:

  /** A lazy table source over `resultSet`, which this source takes ownership of and closes. */
  def source(resultSet: java.sql.ResultSet): TableSource =
    new ResultSetSource(ScalaJdbc.source(resultSet))
