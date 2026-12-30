package com.ewoodbury.scarlet.execution

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * Assignment 1215: the complete Java program in `docs/JAVA-QUICKSTART.md` compiles as a class
 * outside `com.ewoodbury.scarlet`, runs, and prints exactly the output the page shows.
 */
final class TestJavaQuickstart1215 extends AnyFlatSpec with Matchers:

  private final case class Block(lang: String, lines: List[String])

  private def parseBlocks(text: String): List[Block] =
    val state0 = (false, "", List.empty[String], List.empty[Block])
    val (_, _, _, doneReversed) =
      text.linesIterator.foldLeft(state0) { (acc, line) =>
        val (inside, lang, currentLines, blocks) = acc
        if !inside && line.startsWith("```") then
          (true, line.drop(3).trim, List.empty[String], blocks)
        else if inside && line.trim == "```" then
          (false, "", List.empty[String], Block(lang, currentLines.reverse) :: blocks)
        else if inside then (true, lang, line :: currentLines, blocks)
        else acc
      }
    doneReversed.reverse

  private def findGuide(): Path =
    def seek(cursor: Path): Path =
      if cursor == null then
        fail("docs/JAVA-QUICKSTART.md not found from " + System.getProperty("user.dir"))
      val candidate = cursor.resolve("docs").resolve("JAVA-QUICKSTART.md")
      if Files.isRegularFile(candidate) then candidate else seek(cursor.getParent)
    seek(Path.of(System.getProperty("user.dir")).toAbsolutePath)

  "the Java quickstart" should "compile, run, and print the documented output" in {
    val blocks = parseBlocks(Files.readString(findGuide(), StandardCharsets.UTF_8))
    val javaBlocks = blocks.filter(_.lang == "java")
    val textBlocks = blocks.filter(_.lang == "text")
    javaBlocks.nonEmpty shouldBe true
    textBlocks.nonEmpty shouldBe true
    val source = javaBlocks.headOption.map(_.lines.mkString("\n")).getOrElse(fail("no java block"))
    val expected =
      textBlocks.headOption.map(_.lines.mkString("\n")).getOrElse(fail("no text block"))
    val dir = Files.createTempDirectory("scarlet-quickstart-1215")
    try
      val file = dir.resolve("Quickstart.java")
      Files.writeString(file, source, StandardCharsets.UTF_8)
      val cp = System.getProperty("java.class.path")
      val compile = new ProcessBuilder(
        Path.of(System.getProperty("java.home"), "bin", "javac").toString,
        "-cp",
        cp,
        "-d",
        dir.toString,
        file.toString,
      ).redirectErrorStream(true).start()
      val compileOut = new String(compile.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
      withClue(compileOut) { compile.waitFor() shouldBe 0 }
      val run = new ProcessBuilder(
        Path.of(System.getProperty("java.home"), "bin", "java").toString,
        "-cp",
        cp + java.io.File.pathSeparator + dir.toString,
        "Quickstart",
      ).redirectErrorStream(true).start()
      val out = new String(run.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
      run.waitFor() shouldBe 0
      withClue(out) { out.trim shouldBe expected.trim }
    finally
      Files.deleteIfExists(dir.resolve("Quickstart.java"))
      Files.deleteIfExists(dir.resolve("Quickstart.class"))
      Files.deleteIfExists(dir)
  }
