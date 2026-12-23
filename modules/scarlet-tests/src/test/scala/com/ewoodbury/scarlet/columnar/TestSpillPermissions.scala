package com.ewoodbury.scarlet.columnar
import java.nio.file.attribute.PosixFilePermission
import java.nio.file.{FileSystems, Files, Path}

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/**
 * Spill directories and spill files are private to the owning user on POSIX: a newly created spill
 * directory is `rwx------` and a published spill file is `rw-------`. An existing directory keeps
 * its permissions; a file system without the `posix` attribute view cancels the suite.
 */
final class TestSpillPermissions extends AnyFunSuite with Matchers:

  private def posix: Boolean =
    FileSystems.getDefault.supportedFileAttributeViews.contains("posix")

  private def requirePosix(): Unit =
    if !posix then cancel("the file system has no posix attribute view")

  private val ownerDirectory: java.util.Set[PosixFilePermission] =
    java.util.Set.of(
      PosixFilePermission.OWNER_READ,
      PosixFilePermission.OWNER_WRITE,
      PosixFilePermission.OWNER_EXECUTE,
    )

  private val ownerFile: java.util.Set[PosixFilePermission] =
    java.util.Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE)

  private val everyUser: java.util.Set[PosixFilePermission] =
    java.util.Set.of(
      PosixFilePermission.OWNER_READ,
      PosixFilePermission.OWNER_WRITE,
      PosixFilePermission.OWNER_EXECUTE,
      PosixFilePermission.GROUP_READ,
      PosixFilePermission.GROUP_WRITE,
      PosixFilePermission.GROUP_EXECUTE,
      PosixFilePermission.OTHERS_READ,
      PosixFilePermission.OTHERS_WRITE,
      PosixFilePermission.OTHERS_EXECUTE,
    )

  private def intBatch(values: Seq[Int]): ColumnBatch =
    val column = Int32Column.of(values.toArray, Validity.allValid(values.length), values.length)
    new ColumnBatch(Vector(LogicalType.Int32), Vector(column), values.length)

  test("a new spill directory is rwx------ and a published file is rw-------") {
    requirePosix()
    val parent = Files.createTempDirectory("scarlet-perms")
    val dir = parent.resolve("spill")
    try
      val store = SpillStore.open(dir)
      try
        Files.getPosixFilePermissions(dir) shouldBe ownerDirectory
        val file = store.write(Vector(intBatch(Seq(1, 2, 3))))
        Files.getPosixFilePermissions(file.location) shouldBe ownerFile
      finally store.close()
    finally cleanup(dir, parent)
  }

  test("an existing permissive directory keeps its permissions and new files stay private") {
    requirePosix()
    val parent = Files.createTempDirectory("scarlet-perms")
    val dir = parent.resolve("spill")
    try
      val _ = Files.createDirectories(dir)
      val _ = Files.setPosixFilePermissions(dir, everyUser)
      val store = SpillStore.open(dir)
      try
        Files.getPosixFilePermissions(dir) shouldBe everyUser
        val file = store.write(Vector(intBatch(Seq(1))))
        Files.getPosixFilePermissions(file.location) shouldBe ownerFile
      finally store.close()
    finally cleanup(dir, parent)
  }

  private def cleanup(dir: Path, parent: Path): Unit =
    SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
    val _ = Files.deleteIfExists(dir)
    val _ = Files.deleteIfExists(parent)
