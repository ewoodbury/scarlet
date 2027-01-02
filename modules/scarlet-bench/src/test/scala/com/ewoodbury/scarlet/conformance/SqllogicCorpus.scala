package com.ewoodbury.scarlet.conformance

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardCopyOption}

import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** Pinned DuckDB sqllogictest corpus fetch into a cache folder outside git. */
@SuppressWarnings(Array("org.wartremover.warts.All"))
object SqllogicCorpus:

  val DefaultTag = "v2.0.1"
  val DefaultCommit = "8d78114e90a53823803660bf821f6073ac87da8c"
  val DefaultUrl = "https://github.com/duckdb/duckdb.git"

  final case class Roots(corpusRoot: Path, repoRoot: Path)

  def defaultCacheRoot: Path =
    sys.env
      .get("SCARLET_DUCKDB_CORPUS")
      .filter(_.trim.nonEmpty)
      .map(Paths.get(_))
      .getOrElse(Paths.get("modules", "scarlet-bench", "target", "duckdb-corpus"))

  def resolve(
      existingRoot: Option[Path],
      cacheRoot: Path = defaultCacheRoot,
      tag: String = DefaultTag,
      commit: String = DefaultCommit,
      url: String = DefaultUrl,
      fetch: Boolean = true,
  ): Roots =
    existingRoot match
      case Some(root) => rootsOf(root)
      case None =>
        if !fetch then throw new IllegalArgumentException("no corpus root and fetch is disabled")
        val repo = ensure(cacheRoot, tag, commit, url)
        Roots(repo.resolve("test").resolve("sql"), repo)

  def rootsOf(root: Path): Roots =
    val absolute = root.toAbsolutePath.normalize()
    if Files.isDirectory(absolute.resolve("test").resolve("sql")) then
      Roots(absolute.resolve("test").resolve("sql"), absolute)
    else if Files.isDirectory(absolute) then
      val name = Option(absolute.getFileName).map(_.toString).getOrElse("")
      if name == "sql" && Option(absolute.getParent)
          .flatMap(parent => Option(parent.getFileName))
          .exists(_.toString == "test")
      then Roots(absolute, absolute.getParent.getParent)
      else Roots(absolute, absolute)
    else throw new IllegalArgumentException(s"corpus root does not exist: $root")

  def ensure(
      cacheRoot: Path,
      tag: String = DefaultTag,
      commit: String = DefaultCommit,
      url: String = DefaultUrl,
  ): Path =
    val target = cacheRoot.toAbsolutePath.normalize().resolve(commit)
    if Files.isDirectory(target.resolve("test").resolve("sql")) then target
    else
      Files.createDirectories(target.getParent)
      val temp = Files.createTempDirectory(target.getParent, commit.take(8) + "-")
      val _ = Files.deleteIfExists(temp)
      try
        run(
          Seq(
            "git",
            "clone",
            "--filter=blob:none",
            "--no-checkout",
            "--depth",
            "1",
            "--branch",
            tag,
            url,
            temp.toString,
          ),
        )
        run(Seq("git", "-C", temp.toString, "sparse-checkout", "init", "--cone"))
        run(Seq("git", "-C", temp.toString, "sparse-checkout", "set", "test/sql"))
        run(Seq("git", "-C", temp.toString, "checkout", tag))
        val actual = capture(Seq("git", "-C", temp.toString, "rev-parse", "HEAD")).trim
        if actual != commit then
          throw new IllegalStateException(
            s"corpus commit mismatch: wanted $commit for $tag, fetched $actual",
          )
        Files.writeString(
          temp.resolve(".scarlet-corpus"),
          s"url=$url\ntag=$tag\ncommit=$commit\n",
          StandardCharsets.UTF_8,
        )
        try Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE)
        catch
          case _: java.nio.file.FileAlreadyExistsException =>
            deleteTree(temp)
            if !Files.isDirectory(target.resolve("test").resolve("sql")) then
              throw new IllegalStateException(s"corpus cache $target was not usable")
        target
      catch
        case NonFatal(error) =>
          try deleteTree(temp)
          catch case NonFatal(_) => ()
          throw error

  def run(command: Seq[String]): Unit =
    val output = capture(command)
    val _ = output

  def capture(command: Seq[String]): String =
    val builder = new ProcessBuilder(command.asJava)
    builder.redirectErrorStream(true)
    val process = builder.start()
    val output =
      try new String(process.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
      finally process.getInputStream.close()
    val _ = output.length
    val exit = process.waitFor()
    if exit != 0 then
      throw new IllegalStateException(
        s"command failed ($exit): ${command.mkString(" ")}\n${output.take(4000)}",
      )
    output

  private def deleteTree(path: Path): Unit =
    if Files.exists(path) then
      val walk = Files.walk(path)
      try
        walk
          .iterator()
          .asScala
          .toVector
          .sortBy(_.getNameCount)
          .reverse
          .foreach(item => Files.deleteIfExists(item))
      finally walk.close()

end SqllogicCorpus
