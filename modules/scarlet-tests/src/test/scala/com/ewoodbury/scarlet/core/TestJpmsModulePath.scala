package com.ewoodbury.scarlet.core

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters.*

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * Builds a named consumer module and runs engine, Dataset, SQL, and Parquet on the module path.
 */
class TestJpmsModulePath extends AnyFlatSpec with Matchers:

  private val moduleInfo =
    """module scarlet.consumer {
      |  requires com.ewoodbury.scarlet.api;
      |  requires com.ewoodbury.scarlet.sql;
      |  requires com.ewoodbury.scarlet.parquet;
      |}
      |""".stripMargin

  private val mainSource =
    """package consumer;
      |
      |import java.nio.file.Files;
      |import java.nio.file.Path;
      |import java.util.Map;
      |import com.ewoodbury.scarlet.javaapi.Columns;
      |import com.ewoodbury.scarlet.javaapi.ScarletEngine;
      |import com.ewoodbury.scarlet.javaapi.Table;
      |import com.ewoodbury.scarlet.javaapi.parquet.Parquet;
      |import com.ewoodbury.scarlet.javaapi.sql.Engine;
      |import com.ewoodbury.scarlet.javaapi.sql.QueryResult;
      |
      |public final class Main {
      |  public static void main(String[] args) throws Exception {
      |    Module execution = ModuleLayer.boot().findModule("com.ewoodbury.scarlet.execution")
      |        .orElseThrow();
      |    Module parquet = ModuleLayer.boot().findModule("com.ewoodbury.scarlet.parquet")
      |        .orElseThrow();
      |    if (!execution.canRead(parquet)) throw new AssertionError("execution cannot read parquet");
      |    Table table = Table.builder().int32("id", new int[] {1, 2, 3}).build();
      |    try (ScarletEngine engine = ScarletEngine.create()) {
      |      if (engine.count(table) != 3L) throw new AssertionError("dataset count");
      |    }
      |    try (Engine engine = Engine.create()) {
      |      QueryResult result = engine.sql("select sum(id) as s from t", Map.of("t", table));
      |      if (!result.isScalar() || ((Number) result.scalarValue()).longValue() != 6L)
      |        throw new AssertionError("sql sum");
      |    }
      |    Path path = Files.createTempFile("scarlet-jpms-", ".parquet");
      |    try {
      |      Parquet.write(table, path);
      |      Table read = Parquet.read(path, Columns.builder().int32("id").build());
      |      try (ScarletEngine engine = ScarletEngine.create()) {
      |        if (engine.count(read) != 3L) throw new AssertionError("parquet count");
      |      }
      |    } finally {
      |      Files.deleteIfExists(path);
      |    }
      |    System.out.println("JPMS_OK dataset=3 sql=6 parquet=3");
      |  }
      |}
      |""".stripMargin

  private def run(command: Seq[String]): (Int, String) =
    val process = new ProcessBuilder(command.asJava).redirectErrorStream(true).start()
    val output = new String(process.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
    (process.waitFor(), output)

  private def runtimeJar(path: Path): Boolean =
    val name = path.getFileName.toString
    name.endsWith(".jar") &&
    (name.startsWith("scala-library-") || name.startsWith("scala3-library_3-") ||
      name.startsWith("jsqlparser-") || name.startsWith("aircompressor-"))

  private def deleteTree(root: Path): Unit =
    val stream = Files.walk(root)
    try
      stream
        .sorted(java.util.Comparator.reverseOrder[Path]())
        .forEach(path => { val _ = Files.deleteIfExists(path) })
    finally stream.close()

  "a module-path consumer" should "create engines, run Dataset and SQL, and read Parquet" in {
    val modulePath = sys
      .props("java.class.path")
      .split(File.pathSeparatorChar)
      .toVector
      .flatMap { raw =>
        val path = Paths.get(raw)
        if Files.isDirectory(path) && Files.exists(path.resolve("module-info.class")) then
          Some(path)
        else if Files.isRegularFile(path) && runtimeJar(path) then Some(path)
        else None
      }
      .map(_.toAbsolutePath.toString)
      .distinct
      .mkString(File.pathSeparator)
    val work = Files.createTempDirectory("scarlet-jpms-consumer")
    try
      val source = work.resolve("src")
      val output = work.resolve("out")
      Files.createDirectories(source.resolve("consumer"))
      Files.writeString(source.resolve("module-info.java"), moduleInfo)
      Files.writeString(source.resolve("consumer").resolve("Main.java"), mainSource)
      val javaHome = Paths.get(sys.props("java.home"), "bin")
      val javac = javaHome.resolve("javac").toString
      val java = javaHome.resolve("java").toString
      val (compileExit, compileOut) = run(
        Seq(
          javac,
          "--release",
          "17",
          "--module-path",
          modulePath,
          "-d",
          output.toString,
          source.resolve("module-info.java").toString,
          source.resolve("consumer").resolve("Main.java").toString,
        ),
      )
      withClue(s"javac output:\n$compileOut") { compileExit shouldBe 0 }
      val (runExit, runOut) = run(
        Seq(
          java,
          "--module-path",
          modulePath + File.pathSeparator + output.toString,
          "-m",
          "scarlet.consumer/consumer.Main",
        ),
      )
      withClue(s"java output:\n$runOut") {
        runExit shouldBe 0
        runOut should include("JPMS_OK dataset=3 sql=6 parquet=3")
      }
      info(runOut.trim)
    finally deleteTree(work)
  }
