package com.ewoodbury.scarlet.parquet.internal

import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters.*

import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * Finds the files of a table and their schema. The list and the schema are read once, when the
 * source is made, so a query never sees half of a new write.
 */
@SuppressWarnings(Array("org.wartremover.warts.SeqApply"))
private[parquet] object ParquetDiscovery:

  /** One file, or all Parquet files below a folder. */
  def table(path: Path): ParquetReaderInternal.ParquetTable =
    if Files.isDirectory(path) then of(below(path)) else table(Vector(path))

  /** These files, in this order. */
  def table(paths: Vector[Path]): ParquetReaderInternal.ParquetTable =
    if paths.isEmpty then throw ScarletFailure.user("the list of Parquet files is empty")
    paths.foreach { path =>
      if Files.isDirectory(path) then
        throw ScarletFailure.user(s"$path is a folder, and a list takes files only")
      if !Files.exists(path) then throw ScarletFailure.user(s"$path does not exist")
    }
    of(paths)

  def schema(path: Path): Vector[ColumnField] =
    schemaOf(if Files.isDirectory(path) then below(path) else Vector(path))._2

  private def of(paths: Vector[Path]): ParquetReaderInternal.ParquetTable =
    new ParquetReaderInternal.ParquetTable(schemaOf(paths)._1)

  /** The first file gives the names, the kinds and the order. All others must agree. */
  private def schemaOf(paths: Vector[Path]): (ParquetFiles, Vector[ColumnField]) =
    val fields = firstFields(paths(0))
    val files = new ParquetFiles(paths, fields, byName = true)
    if paths.sizeIs > 1 then files.survey().close()
    (files, fields)

  private def firstFields(path: Path): Vector[ColumnField] =
    if !Files.exists(path) then throw ScarletFailure.user(s"$path does not exist")
    val file = new java.io.RandomAccessFile(path.toFile, "r")
    try
      val leaves = ParquetFiles.footer(path, file).leaves
      val names = leaves.map(_.name)
      val repeated = names.diff(names.distinct)
      if repeated.nonEmpty then
        throw ScarletFailure.user(s"$path has more than one column named '${repeated(0)}'")
      leaves.map(leaf => ColumnField(leaf.name, leaf.kind))
    finally file.close()

  /**
   * The files below `folder` that end in `.parquet`, sorted by their path. Names that start with
   * `_` or `.` are what writers leave behind, and links to other folders are not followed.
   */
  private def below(folder: Path): Vector[Path] =
    val walk = Files.walk(folder.toRealPath())
    val root = folder.toRealPath()
    val found =
      try
        walk
          .iterator()
          .asScala
          .map(path => (path, root.relativize(path).iterator().asScala.map(_.toString).toVector))
          .filter((path, names) =>
            names.lastOption.exists(_.endsWith(".parquet")) &&
              !names.exists(name => name.startsWith("_") || name.startsWith(".")) &&
              Files.isRegularFile(path),
          )
          .toVector
      finally walk.close()
    found.foreach { (path, names) =>
      val partitions = names.dropRight(1).filter(_.indexOf('=') > 0)
      if partitions.nonEmpty then
        throw ScarletFailure.unsupported(
          s"$path is in the partition folder '${partitions(0)}', and reading a column from a " +
            "folder's name is not supported",
        )
    }
    if found.isEmpty then throw ScarletFailure.user(s"$folder has no .parquet files")
    found
      .sortBy((_, names) => names.mkString("/"))
      .map((_, names) => names.foldLeft(folder)((path, name) => path.resolve(name)))
