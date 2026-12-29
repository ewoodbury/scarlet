package com.ewoodbury.scarlet.io

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Assignment 939: the path forms of CsvWriter and NdjsonWriter write through a temporary sibling
 * file and rename it into place only on success, and both stream forms write rows one at a time. A
 * non-finite value partway through the input must leave no final file and no temporary file
 * behind.
 */
class TestWriterStreaming939 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val quoted = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3)),
      WideInput.strings("txt", Array("a,b", "x\"y", "plain")),
    ),
    1,
  )

  private val withNaN = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3)),
      WideInput.doubles("f", Array(1.0, Double.NaN, 3.0)),
    ),
    1,
  )

  private def tempDir(): Path =
    Files.createTempDirectory("writer-streaming-939")

  private def leftoverFiles(dir: Path): List[String] =
    val stream = Files.list(dir)
    try
      stream.iterator().asScala.toList.map(_.getFileName.toString).sorted
    finally stream.close()

  "the csv path form" should "write the same bytes as the stream form" in {
    val dir = tempDir()
    val path = dir.resolve("out.csv")
    CsvWriter.write(quoted, path)
    val expected = new ByteArrayOutputStream()
    CsvWriter.write(quoted, expected, ',', includeHeader = true)
    Files.readString(path) shouldBe new String(expected.toByteArray, StandardCharsets.UTF_8)
    Files.readString(path) shouldBe "id,txt\n1,\"a,b\"\n2,\"x\"\"y\"\n3,plain\n"
  }

  "the ndjson path form" should "write the same bytes as the stream form" in {
    val dir = tempDir()
    val path = dir.resolve("out.ndjson")
    NdjsonWriter.write(quoted, path)
    val expected = new ByteArrayOutputStream()
    NdjsonWriter.write(quoted, expected)
    Files.readString(path) shouldBe new String(expected.toByteArray, StandardCharsets.UTF_8)
    Files.readString(path) shouldBe
      "{\"id\":1,\"txt\":\"a,b\"}\n{\"id\":2,\"txt\":\"x\\\"y\"}\n{\"id\":3,\"txt\":\"plain\"}\n"
  }

  "the csv path form" should "leave no final file when a row partway fails" in {
    val dir = tempDir()
    val path = dir.resolve("bad.csv")
    val thrown = the[IllegalArgumentException] thrownBy CsvWriter.write(withNaN, path)
    thrown.getMessage should include("Float64")
    Files.exists(path) shouldBe false
    leftoverFiles(dir) shouldBe List[String]()
  }

  "the ndjson path form" should "leave no final file when a row partway fails" in {
    val dir = tempDir()
    val path = dir.resolve("bad.ndjson")
    val thrown = the[IllegalArgumentException] thrownBy NdjsonWriter.write(withNaN, path)
    thrown.getMessage should include("Float64")
    Files.exists(path) shouldBe false
    leftoverFiles(dir) shouldBe List[String]()
  }

  "the csv path form" should "rename an empty collection into an empty file" in {
    val dir = tempDir()
    val path = dir.resolve("empty.csv")
    val empty = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.empty[Int]),
        WideInput.strings("txt", Array.empty[String]),
      ),
      1,
    )
    CsvWriter.write(empty, path)
    Files.exists(path) shouldBe true
    Files.readString(path) shouldBe ""
    leftoverFiles(dir) shouldBe List("empty.csv")
  }
