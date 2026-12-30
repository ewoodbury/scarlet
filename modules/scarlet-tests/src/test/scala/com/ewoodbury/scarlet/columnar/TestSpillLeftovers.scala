package com.ewoodbury.scarlet.columnar

import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Path}
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.annotation.tailrec
import scala.util.Try

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/** A process that is killed leaves its spill files, and the next one to spill removes them. */
class TestSpillLeftovers extends AnyFlatSpec with Matchers:

  "files of a killed process" should "go when the next store opens, and not before" in {
    val directory = Files.createTempDirectory("scarlet-leftovers")
    val process = new ProcessBuilder(
      Path.of(System.getProperty("java.home"), "bin", "java").toString,
      "-Xmx64m",
      "-cp",
      System.getProperty("java.class.path"),
      "com.ewoodbury.scarlet.columnar.SpillAndHang",
      directory.toString,
    ).redirectError(ProcessBuilder.Redirect.INHERIT).start()
    try
      process.getInputStream.read() shouldBe 'r'.toInt
      val left = SpillStore.listForTest(directory).toSet
      left.map(_.getFileName.toString.split('.').last) shouldBe Set("spill", "tmp")
      // It still runs, so its files are its own.
      SpillStore.withSpill(directory)(_ => ())
      SpillStore.listForTest(directory).toSet shouldBe left

      val _ = process.destroyForcibly()
      process.waitFor(30L, TimeUnit.SECONDS) shouldBe true
      SpillStore.listForTest(directory).toSet shouldBe left
      SpillStore.withSpill(directory)(_ => ())
      SpillStore.listForTest(directory) shouldBe empty
    finally
      val _ = process.destroyForcibly()
      SpillStore.listForTest(directory).foreach(path => Files.deleteIfExists(path))
      val _ = Files.deleteIfExists(directory)
  }

  "a file of an earlier process with the same pid" should "go too" in {
    val directory = Files.createTempDirectory("scarlet-leftovers")
    val pid = ProcessHandle.current.pid
    try
      val old = Vector(s"old.$pid.spill", s"old.$pid.tmp").map(directory.resolve(_))
      val fresh = directory.resolve(s"fresh.$pid.spill")
      (old :+ fresh).foreach(Files.createFile(_))
      old.foreach(Files.setLastModifiedTime(_, FileTime.fromMillis(1000000000000L)))
      SpillStore.withSpill(directory)(_ => ())
      SpillStore.listForTest(directory) shouldBe Vector(fresh)
    finally
      SpillStore.listForTest(directory).foreach(path => Files.deleteIfExists(path))
      val _ = Files.deleteIfExists(directory)
  }

  "writers that open while their store closes" should "leave no file" in {
    val directory = Files.createTempDirectory("scarlet-leftovers")
    try
      (0 until 100).foreach { _ =>
        val store = SpillStore.open(directory)
        val started = new CountDownLatch(1)
        @tailrec def openUntilClosed(most: Int): Unit =
          val opened = Try(store.openWriter(Vector(LogicalType.Int32)))
          started.countDown()
          if opened.isSuccess && most > 1 then openUntilClosed(most - 1)
        val other = new Thread(() => openUntilClosed(50))
        other.start()
        started.await()
        store.close()
        other.join()
        SpillStore.listForTest(directory) shouldBe empty
      }
    finally
      SpillStore.listForTest(directory).foreach(path => Files.deleteIfExists(path))
      val _ = Files.deleteIfExists(directory)
  }

/** Writes one whole file and half of another, says so, and waits to be killed. */
object SpillAndHang:

  def main(args: Array[String]): Unit =
    val store = SpillStore.open(Path.of(args.headOption.getOrElse(sys.error("no directory"))))
    val column = Int32Column.of(Array(1, 2, 3), Validity.allValid(3), 3)
    val batch = new ColumnBatch(Vector(LogicalType.Int32), Vector(column), 3)
    val _ = store.write(Vector(batch))
    store.openWriter(Vector(LogicalType.Int32)).write(batch)
    print("r")
    System.out.flush()
    // Ends with the test when the test itself is killed.
    val _ = System.in.read()
