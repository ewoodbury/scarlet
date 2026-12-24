package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.parser.CCJSqlParserUtil
import net.sf.jsqlparser.statement.select.Select
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.HostText
import com.ewoodbury.scarlet.sql.internal.SqlConvert

/**
 * Listed scalar functions share one registration for dispatch and for [[SqlConvert.aggregate]]
 * exclusion. Count, sum, min, max, and avg stay aggregates.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlScalar extends AnyFlatSpec with Matchers:

  "a listed scalar" should "not be classified as an aggregate" in {
    classified("select upper(w) from t") shouldBe Option.empty[SqlConvert.Aggregate]
    classified("select substring(w from 1 for 2) from t") shouldBe Option
      .empty[SqlConvert.Aggregate]
    classified("select coalesce(w, '') from t") shouldBe Option.empty[SqlConvert.Aggregate]
    classified("select left(w, 1) from t") shouldBe Option.empty[SqlConvert.Aggregate]
    classified("select starts_with(w, 'a') from t") shouldBe Option.empty[SqlConvert.Aggregate]
    classified("select contains(w, 'a') from t") shouldBe Option.empty[SqlConvert.Aggregate]
    classified("select position('a' in w) from t") shouldBe Option.empty[SqlConvert.Aggregate]
    classified("select replace(w, 'a', 'b') from t") shouldBe Option.empty[SqlConvert.Aggregate]
    classified("select translate(w, 'a', 'b') from t") shouldBe Option.empty[SqlConvert.Aggregate]
    classified("select ascii(w) from t") shouldBe Option.empty[SqlConvert.Aggregate]
    classified("select split_part(w, '-', 1) from t") shouldBe Option.empty[SqlConvert.Aggregate]
    classified("select repeat(w, 2) from t") shouldBe Option.empty[SqlConvert.Aggregate]
    classified("select lpad(w, 3, 'x') from t") shouldBe Option.empty[SqlConvert.Aggregate]
    classified("select concat_ws('-', w, w) from t") shouldBe Option.empty[SqlConvert.Aggregate]
    classified("select date_trunc('minute', e) from t") shouldBe Option.empty[SqlConvert.Aggregate]
    classified(
      s"select regexp_replace(w, '${HostText.pattern}', '${HostText.replacement}') from t",
    ) shouldBe Option.empty[SqlConvert.Aggregate]
  }

  "count, sum, min, max, and avg" should "still be classified as aggregates" in {
    classified("select count(*) from t") shouldBe Some(SqlConvert.Aggregate.Count)
    classified("select count(n) from t") match
      case Some(_: SqlConvert.Aggregate.Present) => succeed
      case other => fail(s"expected Present, got $other")
    classified("select count(distinct n) from t") match
      case Some(_: SqlConvert.Aggregate.Distinct) => succeed
      case other => fail(s"expected Distinct, got $other")
    classified("select sum(n) from t") match
      case Some(SqlConvert.Aggregate.Of("sum", _)) => succeed
      case other => fail(s"expected sum, got $other")
    classified("select min(n) from t") match
      case Some(SqlConvert.Aggregate.Of("min", _)) => succeed
      case other => fail(s"expected min, got $other")
    classified("select max(n) from t") match
      case Some(SqlConvert.Aggregate.Of("max", _)) => succeed
      case other => fail(s"expected max, got $other")
    classified("select avg(n) from t") match
      case Some(_: SqlConvert.Aggregate.Avg) => succeed
      case other => fail(s"expected Avg, got $other")
  }

  private def classified(sql: String): Option[SqlConvert.Aggregate] =
    CCJSqlParserUtil.parse(sql) match
      case select: Select =>
        SqlConvert.itemsOf(select.getPlainSelect).headOption match
          case Some(item) => SqlConvert.aggregate(item)
          case None => fail(s"expected a select item: $sql")
      case other => fail(s"expected a select: $other")
