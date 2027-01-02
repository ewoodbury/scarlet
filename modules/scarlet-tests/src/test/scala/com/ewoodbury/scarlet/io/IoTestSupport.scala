package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, File, InputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.sql.{DriverManager, ResultSet}
import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, Row}

/** Shared fixtures for the io test suites: cell collection, temp files, and a close-counting stream. */
object IoTestSupport:

  def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  def tempDir(prefix: String): Path = Files.createTempDirectory(prefix)

  /** Runs `body` on a file in a fresh temp dir, deleting the file and the dir afterwards. */
  def withTempFile(prefix: String, name: String)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory(prefix)
    val file = dir.resolve(name)
    try body(file)
    finally
      val _ = Files.deleteIfExists(file)
      val _ = Files.deleteIfExists(dir)

  def tracking(text: String): TrackingStream =
    TrackingStream(text.getBytes(StandardCharsets.UTF_8))

  /** Writes `bytes` to a temp CSV, runs `sql(path)` against DuckDB, and converts each row with `convert`. */
  def duckCsv(
      prefix: String,
      bytes: Array[Byte],
      sql: File => String,
      convert: ResultSet => Vector[Cell],
  ): List[Vector[Cell]] =
    val file = File.createTempFile(prefix, ".csv")
    try
      Files.write(file.toPath, bytes)
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val rs = connection.createStatement().executeQuery(sql(file))
        def loop(): List[Vector[Cell]] =
          if rs.next() then convert(rs) :: loop() else List.empty
        loop().reverse
      finally connection.close()
    finally file.delete()

  final class TrackingStream(bytes: Array[Byte]) extends InputStream:
    private val in = new ByteArrayInputStream(bytes)
    private val closed = AtomicInteger(0)
    def closes: AtomicInteger = closed
    def read(): Int = in.read()
    override def read(b: Array[Byte], off: Int, len: Int): Int = in.read(b, off, len)
    override def close(): Unit =
      closed.incrementAndGet()
      in.close()
