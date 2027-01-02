package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.Connection

import com.ewoodbury.scarlet.parquet.ParquetReader

/**
 * The TPC-DS part of [[DuckDbProfile]]: all 99 queries, `PROFILE_PART=tpcds`. It is not in `all`,
 * which would take more than twice as long with it.
 *
 * The tables are in `tpcds-sf-<scale>` below the profile directory, one Parquet file each with the
 * sizes of row groups and the compression that DuckDB writes by default. DuckDB's generator makes
 * them when the directory is missing.
 */
object TpcdsPart:

  private val WarmupFactor = 5

  val tables: Vector[String] = Vector(
    "call_center",
    "catalog_page",
    "catalog_returns",
    "catalog_sales",
    "customer",
    "customer_address",
    "customer_demographics",
    "date_dim",
    "household_demographics",
    "income_band",
    "inventory",
    "item",
    "promotion",
    "reason",
    "ship_mode",
    "store",
    "store_returns",
    "store_sales",
    "time_dim",
    "warehouse",
    "web_page",
    "web_returns",
    "web_sales",
    "web_site",
  )

  def file(root: Path, scale: String, table: String): Path =
    root.resolve("tpcds-sf-" + scale).resolve(s"$table.parquet").toAbsolutePath

  private[execution] def run(connection: Connection, settings: DuckDbProfile.Settings): Unit =
    println("SUITE tpcds")
    DuckDbProfile.execute(connection, "INSTALL tpcds")
    DuckDbProfile.execute(connection, "LOAD tpcds")
    val paths = tables.map(name => name -> file(settings.dir, settings.scale.toString, name))
    if !paths.forall((_, path) => Files.exists(path)) then generate(connection, settings, paths)
    paths.foreach { (name, path) =>
      BlindPart.dropRelation(connection, name)
      DuckDbProfile.execute(
        connection,
        s"CREATE VIEW $name AS SELECT * FROM read_parquet('${DuckDbProfile.sqlPath(path)}')",
      )
    }
    val sources = paths
      .map((name, path) =>
        name -> ParquetReader.source(path, DuckDbProfile.schemaOf(connection, path)),
      )
      .toMap
    println(s"tpcds parquetBytes=${paths.map((_, path) => Files.size(path)).sum}")
    val queries = DuckDbProfile
      .duckRows(connection, "SELECT query_nr, query FROM tpcds_queries() ORDER BY query_nr")
      .map(row => DuckDbProfile.NamedSql(s"Q${row.lift(0).getOrElse("?")}", row.lift(1).getOrElse("")))
    DuckDbProfile.report(
      "TPC-DS",
      DuckDbProfile.runQueries(
        connection,
        DuckDbProfile.selected(settings, queries),
        sources,
        // Two runs leave the first queries of the list half compiled, and then they look slow.
        settings.copy(warmup = settings.warmup * WarmupFactor),
        "tpcds",
      ),
    )

  private def generate(
      connection: Connection,
      settings: DuckDbProfile.Settings,
      paths: Vector[(String, Path)],
  ): Unit =
    System.err.println(s"generating TPC-DS sf=${settings.scale}")
    paths.headOption.foreach((_, path) => Files.createDirectories(path.getParent))
    tables.foreach(BlindPart.dropRelation(connection, _))
    DuckDbProfile.execute(connection, s"CALL dsdgen(sf = ${settings.scale})")
    paths.foreach { (name, path) =>
      DuckDbProfile.execute(
        connection,
        s"COPY $name TO '${DuckDbProfile.sqlPath(path)}' (FORMAT PARQUET, COMPRESSION ZSTD)",
      )
    }
