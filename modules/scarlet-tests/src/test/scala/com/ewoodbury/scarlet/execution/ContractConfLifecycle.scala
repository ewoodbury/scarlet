package com.ewoodbury.scarlet.execution

import org.scalatest.{BeforeAndAfterEach, Suite}

/**
 * Shared contract-conf lifecycle for the columnar contract suite family: installs the contract
 * conf before each test and restores the saved one after. [[ColumnarContractFixture]] supplies
 * `installContractConf` and `restoreContractConf`.
 */
trait ContractConfLifecycle extends BeforeAndAfterEach:
  this: Suite =>

  protected def installContractConf(): Unit

  protected def restoreContractConf(): Unit

  override def beforeEach(): Unit =
    super.beforeEach()
    installContractConf()

  override def afterEach(): Unit =
    restoreContractConf()
    ()
