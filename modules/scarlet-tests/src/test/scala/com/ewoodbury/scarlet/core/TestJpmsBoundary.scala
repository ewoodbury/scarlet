package com.ewoodbury.scarlet.core

import java.lang.module.{ModuleDescriptor, ModuleFinder}

import scala.jdk.CollectionConverters.*

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Reads the module-info.class files the build compiled into each module class directory. */
class TestJpmsBoundary extends AnyFlatSpec with Matchers:

  private val descriptors: Map[String, ModuleDescriptor] =
    sys
      .props("java.class.path")
      .split(java.io.File.pathSeparatorChar)
      .toVector
      .flatMap { raw =>
        val path = java.nio.file.Paths.get(raw)
        if (
          java.nio.file.Files.isDirectory(path) &&
          java.nio.file.Files.exists(path.resolve("module-info.class"))
        )
          ModuleFinder.of(path).findAll().asScala.map(_.descriptor()).toVector
        else Vector.empty[ModuleDescriptor]
      }
      .map(descriptor => descriptor.name() -> descriptor)
      .toMap

  private def module(name: String): ModuleDescriptor =
    withClue(s"modules on the test classpath: ${descriptors.keys.toVector.sorted}") {
      descriptors.get(name)
    }.getOrElse(fail(s"missing module $name"))

  private def unqualified(descriptor: ModuleDescriptor): Set[String] =
    descriptor.exports().asScala.filterNot(_.isQualified).map(_.source()).toSet

  private def targets(descriptor: ModuleDescriptor, pkg: String): Set[String] =
    descriptor
      .exports()
      .asScala
      .filter(item => item.isQualified && item.source() == pkg)
      .flatMap(_.targets().asScala)
      .toSet

  private def requires(descriptor: ModuleDescriptor, name: String): Boolean =
    descriptor.requires().asScala.exists(_.name() == name)

  "published modules" should "export only the public packages to outside modules" in {
    descriptors.keySet shouldBe Set(
      "com.ewoodbury.scarlet.core",
      "com.ewoodbury.scarlet.api",
      "com.ewoodbury.scarlet.runtime",
      "com.ewoodbury.scarlet.columnar",
      "com.ewoodbury.scarlet.execution",
      "com.ewoodbury.scarlet.sql",
      "com.ewoodbury.scarlet.io",
      "com.ewoodbury.scarlet.parquet",
    )
    unqualified(module("com.ewoodbury.scarlet.api")) shouldBe Set(
      "com.ewoodbury.scarlet.api",
      "com.ewoodbury.scarlet.javaapi",
    )
    unqualified(module("com.ewoodbury.scarlet.core")) shouldBe Set("com.ewoodbury.scarlet.core")
    unqualified(module("com.ewoodbury.scarlet.sql")) shouldBe Set(
      "com.ewoodbury.scarlet.sql",
      "com.ewoodbury.scarlet.javaapi.sql",
    )
    unqualified(module("com.ewoodbury.scarlet.io")) shouldBe Set(
      "com.ewoodbury.scarlet.io",
      "com.ewoodbury.scarlet.javaapi.io",
    )
    unqualified(module("com.ewoodbury.scarlet.parquet")) shouldBe Set(
      "com.ewoodbury.scarlet.parquet",
      "com.ewoodbury.scarlet.javaapi.parquet",
    )
    unqualified(module("com.ewoodbury.scarlet.runtime")) shouldBe Set.empty[String]
    unqualified(module("com.ewoodbury.scarlet.columnar")) shouldBe Set.empty[String]
    unqualified(module("com.ewoodbury.scarlet.execution")) shouldBe Set.empty[String]
    targets(module("com.ewoodbury.scarlet.runtime"), "com.ewoodbury.scarlet.runtime") shouldBe Set(
      "com.ewoodbury.scarlet.execution",
    )
    targets(module("com.ewoodbury.scarlet.runtime"), "com.ewoodbury.scarlet.runtime.api") shouldBe
      Set("com.ewoodbury.scarlet.execution")
    targets(
      module("com.ewoodbury.scarlet.runtime"),
      "com.ewoodbury.scarlet.runtime.local",
    ) shouldBe
      Set("com.ewoodbury.scarlet.execution")
    targets(
      module("com.ewoodbury.scarlet.columnar"),
      "com.ewoodbury.scarlet.columnar.internal",
    ) shouldBe Set(
      "com.ewoodbury.scarlet.execution",
      "com.ewoodbury.scarlet.sql",
    )
    targets(
      module("com.ewoodbury.scarlet.api"),
      "com.ewoodbury.scarlet.api.internal",
    ) shouldBe Set(
      "com.ewoodbury.scarlet.execution",
      "com.ewoodbury.scarlet.io",
      "com.ewoodbury.scarlet.parquet",
      "com.ewoodbury.scarlet.sql",
    )
  }

  "module services" should "bind execution through the api service without an export" in {
    val api = module("com.ewoodbury.scarlet.api")
    api.uses().asScala.toSet should contain(
      "com.ewoodbury.scarlet.api.internal.ExecutionModuleSpi",
    )
    val execution = module("com.ewoodbury.scarlet.execution")
    val provides = execution
      .provides()
      .asScala
      .find(_.service() == "com.ewoodbury.scarlet.api.internal.ExecutionModuleSpi")
    provides.map(_.providers().asScala.toSet) shouldBe Some(
      Set("com.ewoodbury.scarlet.execution.ExecutionModuleProvider"),
    )
  }

  "module reads" should "follow the project graph and keep the execution cycle open" in {
    val api = module("com.ewoodbury.scarlet.api")
    requires(api, "com.ewoodbury.scarlet.core") shouldBe true
    requires(api, "com.ewoodbury.scarlet.execution") shouldBe false
    requires(api, "scala.library") shouldBe true
    val execution = module("com.ewoodbury.scarlet.execution")
    requires(execution, "com.ewoodbury.scarlet.api") shouldBe true
    requires(execution, "com.ewoodbury.scarlet.runtime") shouldBe true
    requires(execution, "com.ewoodbury.scarlet.columnar") shouldBe true
    val parquetRead =
      execution.requires().asScala.find(_.name() == "com.ewoodbury.scarlet.parquet")
    parquetRead.map(_.modifiers().asScala.toSet) shouldBe Some(
      Set(ModuleDescriptor.Requires.Modifier.STATIC),
    )
    requires(execution, "jdk.jfr") shouldBe true
    requires(module("com.ewoodbury.scarlet.sql"), "net.sf.jsqlparser") shouldBe true
    requires(module("com.ewoodbury.scarlet.io"), "java.sql") shouldBe true
    requires(module("com.ewoodbury.scarlet.parquet"), "aircompressor") shouldBe true
  }
