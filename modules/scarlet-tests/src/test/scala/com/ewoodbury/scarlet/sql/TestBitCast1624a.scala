package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.ScarletUnsupportedFailure

/**
 * W1624a, from DuckDB `cast/test_bit_cast.test`: a BIT string is a binary value,
 * not decimal digits, so `'00001111'::BIT::INTEGER` must be 15, not 1111.
 * Scarlet has no BIT kind, so every `::BIT` cast is a named refusal instead
 * of a wrong answer. Pin that refusal for the record forms (7, 8, 15, 16).
 */
class TestBitCast1624a extends AnyFlatSpec with Matchers:

  private def refused(sql: String): Unit =
    val e = intercept[ScarletUnsupportedFailure](Sql.run(sql, Map.empty))
    e.getMessage should include("is not supported")

  "a BIT literal cast to TINYINT" should "be refused, not read as decimal digits" in {
    refused("select '00001111'::BIT::TINYINT")
  }

  "a BIT literal cast to SMALLINT" should "be refused, not read as decimal digits" in {
    refused("select '00001111'::BIT::SMALLINT")
  }

  "a BIT literal cast to BIGINT" should "be refused, not read as decimal digits" in {
    refused("select '00001111'::BIT::BIGINT")
  }

  "a BIT literal cast to DOUBLE" should "be refused, not read as decimal digits" in {
    refused("select '00001111'::BIT::DOUBLE")
  }

  "a BIT literal cast to a number" should "be refused" in {
    refused("select '00001111'::BIT::INTEGER")
    refused("select '00001111'::BIT::UTINYINT")
  }

  "a BIT cast itself" should "be refused" in {
    refused("select '00001111'::BIT")
  }
