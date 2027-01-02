package com.ewoodbury.scarlet.conformance

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.conformance.SqllogicModel.*

/** Parser for DuckDB's sqllogictest dialect, including loops, includes, and conditions. */
@SuppressWarnings(Array("org.wartremover.warts.All"))
object SqllogicParser:

  def parseFile(path: Path, corpusRoot: Path, repoRoot: Path): Vector[Node] =
    val lines = readLines(path)
    new Parser(lines, path.getParent, corpusRoot, repoRoot, 0).parseAll()

  def parseText(
      text: String,
      baseDir: Path,
      corpusRoot: Path,
      repoRoot: Path,
  ): Vector[Node] =
    new Parser(text.split("\n", -1).toVector, baseDir, corpusRoot, repoRoot, 0).parseAll()

  private def readLines(path: Path): Vector[String] =
    val bytes = Files.readAllBytes(path)
    val text = new String(bytes, StandardCharsets.UTF_8)
    text.split("\n", -1).toVector

  private final class Parser(
      lines: Vector[String],
      baseDir: Path,
      corpusRoot: Path,
      repoRoot: Path,
      depth: Int,
  ):
    private var i = 0

    def parseAll(): Vector[Node] =
      val (nodes, _) = parseNodes(untilEndloop = false)
      nodes

    private def lineAt(at: Int): String = lines(at).stripSuffix("\r")

    private def isEmptyOrComment(line: String): Boolean =
      val t = line.trim
      t.isEmpty || t.startsWith("#")

    private def parseNodes(untilEndloop: Boolean): (Vector[Node], Boolean) =
      val out = ArrayBuffer.empty[Node]
      var pending = Vector.empty[Condition]
      var stopped = false
      while i < lines.length && !stopped do
        val line = lineAt(i)
        val trimmed = line.trim
        if trimmed.isEmpty || trimmed.startsWith("#") then i += 1
        else
          val tokens = trimmed.split("\\s+").toVector
          val head = tokens.headOption.getOrElse("")
          if head == "endloop" then
            if untilEndloop then
              i += 1
              stopped = true
            else
              out += DirectiveNode("unexpected-endloop", Vector.empty, pending, i + 1)
              pending = Vector.empty
              i += 1
          else if head == "skipif" || head == "onlyif" then
            val rest =
              if trimmed.length > head.length then trimmed.substring(head.length).trim else ""
            pending :+= Condition(rest, head == "skipif", i + 1)
            i += 1
          else if head == "statement" || head == "query" then
            val conditions = pending
            pending = Vector.empty
            val (node, next) = parseBlock(head, tokens, i, conditions)
            out += node
            i = next
          else if head == "loop" || head == "concurrentloop" ||
            head == "foreach" || head == "concurrentforeach"
          then
            val conditions = pending
            pending = Vector.empty
            out += parseLoop(head, tokens, i, conditions)
          else if head == "include" then
            val raw =
              if trimmed.length > head.length then trimmed.substring(head.length).trim else ""
            val conditions = pending
            pending = Vector.empty
            resolvedInclude(raw) match
              case Some(path) if depth < 8 =>
                val includedLines = readLines(path)
                val included =
                  new Parser(includedLines, path.getParent, corpusRoot, repoRoot, depth + 1)
                    .parseAll()
                out ++= included
              case _ =>
                out += DirectiveNode("include-missing", Vector(raw), conditions, i + 1)
            i += 1
          else
            val conditions = pending
            pending = Vector.empty
            out += DirectiveNode(head, tokens.drop(1), conditions, i + 1)
            i += 1
      (out.toVector, stopped)

    private def parseLoop(
        head: String,
        tokens: Vector[String],
        atLine: Int,
        conditions: Vector[Condition],
    ): Node =
      val isLoop = head == "loop" || head == "concurrentloop"
      val concurrent = head == "concurrentloop" || head == "concurrentforeach"
      if tokens.lengthCompare(if isLoop then 4 else 3) < 0 then
        i += 1
        DirectiveNode("parse-error", Vector("bad " + head + " header"), conditions, atLine + 1)
      else
        val iterator = tokens(1)
        val (values, start, end) =
          if isLoop then
            try (Vector.empty[String], tokens(2).toInt, tokens(3).toInt)
            catch
              case _: NumberFormatException =>
                (Vector.empty[String], 0, 0)
          else
            val v = tokens.drop(2).toVector
            (v, 0, v.size)
        i += 1
        val (body, _) = parseNodes(untilEndloop = true)
        LoopNode(iterator, values, start, end, concurrent, body, conditions, atLine + 1)

    private def parseBlock(
        head: String,
        tokens: Vector[String],
        atLine: Int,
        conditions: Vector[Condition],
    ): (TestNode, Int) =
      var j = atLine + 1
      val sqlBuf = ArrayBuffer.empty[String]
      while j < lines.length && !isEmptyOrComment(lines(j)) && lineAt(j) != "----" do
        sqlBuf += lineAt(j)
        j += 1
      val sql = sqlBuf.mkString("\n").trim
      if head == "statement" then
        val expect = tokens.lift(1).getOrElse("ok")
        val connection = tokens.lift(2)
        var expectedError = ""
        if (expect == "error" || expect == "maybe") && j < lines.length && lineAt(j) == "----" then
          j += 1
          val err = ArrayBuffer.empty[String]
          while j < lines.length && lineAt(j).nonEmpty do
            err += lineAt(j)
            j += 1
          expectedError = err.mkString("\n")
        val block = TestBlock(
          "statement",
          expect,
          "",
          SortMode.NoSort,
          connection,
          None,
          sql,
          Vector.empty,
          expectedError,
          conditions,
          atLine + 1,
        )
        (TestNode(block), j)
      else
        val params = tokens.drop(1)
        val types = params.headOption.getOrElse("")
        var sort = SortMode.NoSort
        var connection = Option.empty[String]
        var label = Option.empty[String]
        if params.lengthCompare(1) > 0 then
          params(1) match
            case "nosort" | "none" => sort = SortMode.NoSort
            case "rowsort" | "sort" => sort = SortMode.RowSort
            case "valuesort" => sort = SortMode.ValueSort
            case other => connection = Some(other)
        if params.lengthCompare(2) > 0 then label = Some(params(2))
        val expected = ArrayBuffer.empty[String]
        if j < lines.length && lineAt(j) == "----" then
          j += 1
          while j < lines.length && lineAt(j).nonEmpty do
            expected += lineAt(j)
            j += 1
        val block = TestBlock(
          "query",
          "",
          types,
          sort,
          connection,
          label,
          sql,
          expected.toVector,
          "",
          conditions,
          atLine + 1,
        )
        (TestNode(block), j)

    private def resolvedInclude(raw: String): Option[Path] =
      val rel =
        if raw.startsWith("\"") && raw.endsWith("\"") then raw.drop(1).dropRight(1) else raw
      val candidates = Vector(
        Option(corpusRoot).map(_.resolve(rel)),
        Option(repoRoot).map(_.resolve(rel)),
        Option(baseDir).map(_.resolve(rel)),
        Option(repoRoot).map(_.resolve(rel.stripPrefix("test/sql/"))),
      ).flatten
      candidates.find(path => Files.exists(path))

end SqllogicParser
