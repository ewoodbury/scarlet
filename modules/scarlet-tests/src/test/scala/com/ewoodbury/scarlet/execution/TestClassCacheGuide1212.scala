package com.ewoodbury.scarlet.execution

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.jar.{JarOutputStream, Manifest}
import java.util.zip.ZipEntry

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * Assignment 1212: every fenced shell block in `docs/CLASS-CACHE.md` runs, for the JDK in use.
 * Blocks are labeled by the JDK they need (`all`, `jdk17`, `jdk19`, `jdk24`); the test runs the
 * applicable ones in document order and checks that each archive is created, loaded, and returns
 * the same rows as a plain run. The demo source is taken from the document's `java` block, and the
 * classpath is repackaged into jars first, because class archives need jars.
 */
final class TestClassCacheGuide1212 extends AnyFlatSpec with Matchers:

  private final case class Block(lang: String, label: String, lines: List[String])

  private def parseBlocks(text: String): List[Block] =
    val state0 = (false, "", "", List.empty[String], List.empty[Block])
    val (_, _, _, _, doneReversed) =
      text.linesIterator.foldLeft(state0) { (acc, line) =>
        val (inside, currentLang, currentLabel, currentLines, blocks) = acc
        if !inside && line.startsWith("```") then
          val parts = line.drop(3).trim.split("\\s+").toList
          (
            true,
            parts.headOption.getOrElse(""),
            parts.drop(1).headOption.getOrElse(""),
            List.empty[String],
            blocks,
          )
        else if inside && line.trim == "```" then
          (
            false,
            "",
            "",
            List.empty[String],
            Block(currentLang, currentLabel, currentLines.reverse) :: blocks,
          )
        else if inside then (true, currentLang, currentLabel, line :: currentLines, blocks)
        else acc
      }
    doneReversed.reverse

  private def findGuide(): Path =
    def seek(cursor: Path): Path =
      if cursor == null then
        fail("docs/CLASS-CACHE.md not found from " + System.getProperty("user.dir"))
      val candidate = cursor.resolve("docs").resolve("CLASS-CACHE.md")
      if Files.isRegularFile(candidate) then candidate else seek(cursor.getParent)
    seek(Path.of(System.getProperty("user.dir")).toAbsolutePath)

  private def jarUp(entry: Path, dest: Path): Unit =
    val out = new JarOutputStream(Files.newOutputStream(dest), new Manifest())
    try
      def walk(p: File): Unit =
        if p.isDirectory then p.listFiles().sortBy(_.getName).foreach(walk)
        else if p.getName.endsWith(".class") || p.getName.endsWith(".properties") then
          val name = entry.relativize(p.toPath).toString.replace(File.separatorChar, '/')
          out.putNextEntry(new ZipEntry(name))
          out.write(Files.readAllBytes(p.toPath))
          out.closeEntry()
      walk(entry.toFile)
    finally out.close()

  private def runScript(script: String, env: Map[String, String]): (Int, String) =
    val builder = new ProcessBuilder("bash", "-c", script).redirectErrorStream(true)
    env.foreach { case (key, value) => builder.environment().put(key, value) }
    val process = builder.start()
    val out = new String(process.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
    (process.waitFor(), out)

  "the class cache guide" should "run every applicable shell block" in {
    val guide = findGuide()
    val blocks = parseBlocks(Files.readString(guide, StandardCharsets.UTF_8))
    val javaBlocks = blocks.filter(_.lang == "java")
    val shellBlocks = blocks.filter(_.lang == "sh")
    javaBlocks.nonEmpty shouldBe true
    shellBlocks.nonEmpty shouldBe true
    val major = Runtime.version().feature()
    def applies(block: Block): Boolean = block.label match
      case "all" | "jdk17" => true
      case "jdk19" => major >= 19
      case "jdk24" => major >= 24
      case other => fail(s"unknown shell block label $other")
    val applicable = shellBlocks.filter(applies)
    val work = Files.createTempDirectory("scarlet-class-cache-1212")
    try
      Files.writeString(
        work.resolve("CacheDemo.java"),
        javaBlocks.headOption
          .map(_.lines.mkString("\n"))
          .getOrElse(fail("no java block in the guide")),
        StandardCharsets.UTF_8,
      )
      val jarred = System
        .getProperty("java.class.path")
        .split(java.io.File.pathSeparatorChar)
        .toList
        .zipWithIndex
        .map { (entry, index) =>
          val path = Path.of(entry)
          if Files.isDirectory(path) then
            val jar = work.resolve(s"module-$index.jar")
            jarUp(path, jar)
            jar.toString
          else entry
        }
      val env = Map(
        "CP" -> jarred.mkString(java.io.File.pathSeparator),
        "WORK" -> work.toString,
        "JAVA_BIN" -> Path.of(System.getProperty("java.home"), "bin", "java").toString,
      )
      val outputs = applicable.map { block =>
        val (exit, out) = runScript(block.lines.mkString("\n"), env)
        exit shouldBe 0
        (block, out)
      }
      val rows = Set("[1, 2]", "[2, 1]")
      outputs.foreach { case (block, out) =>
        if !block.lines.mkString("\n").contains("javac") then
          rows.forall(out.contains) shouldBe true
      }
      applicable.filter(_.label == "jdk17").foreach { _ =>
        val out =
          outputs.find(_._1.label == "jdk17").map(_._2).getOrElse(fail("jdk17 block did not run"))
        val demoArchive = work.resolve("demo.jsa").toString
        val openedDemo =
          out.contains("Opened archive " + demoArchive) ||
            out.contains("Opened shared archive file " + demoArchive)
        openedDemo shouldBe true
        rows.forall(out.contains) shouldBe true
        Files.isRegularFile(work.resolve("demo.jsa")) shouldBe true
      }
      if major >= 19 then
        applicable.filter(_.label == "jdk19").foreach { _ =>
          val out = outputs
            .find(_._1.label == "jdk19")
            .map(_._2)
            .getOrElse(fail("jdk19 block did not run"))
          val autoArchive = work.resolve("auto.jsa").toString
          val openedAuto =
            out.contains("Opened archive " + autoArchive) ||
              out.contains("Opened shared archive file " + autoArchive)
          openedAuto shouldBe true
          rows.forall(out.contains) shouldBe true
          Files.isRegularFile(work.resolve("auto.jsa")) shouldBe true
        }
      if major >= 24 then
        applicable.filter(_.label == "jdk24").foreach { _ =>
          val out = outputs
            .find(_._1.label == "jdk24")
            .map(_._2)
            .getOrElse(fail("jdk24 block did not run"))
          rows.forall(out.contains) shouldBe true
          Files.isRegularFile(work.resolve("demo.aotcache")) shouldBe true
        }
    finally
      Files.deleteIfExists(work.resolve("CacheDemo.java"))
      Files.deleteIfExists(work.resolve("CacheDemo.class"))
      Files.deleteIfExists(work.resolve("demo.jar"))
      Files.deleteIfExists(work.resolve("demo.jsa"))
      Files.deleteIfExists(work.resolve("auto.jsa"))
      Files.deleteIfExists(work.resolve("demo.aotcache"))
      Files.deleteIfExists(work.resolve("demo.aotconf"))
      work.toFile.listFiles().foreach(_.delete())
      Files.deleteIfExists(work)
  }
