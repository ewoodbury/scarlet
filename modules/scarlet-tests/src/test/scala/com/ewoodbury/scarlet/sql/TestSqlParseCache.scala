package com.ewoodbury.scarlet.sql

import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeUnit}

import net.sf.jsqlparser.statement.Statement
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.ScarletUserException
import com.ewoodbury.scarlet.sql.internal.SqlParse

/** The parser cache: what it shares, what it bounds, and what a slow parse may hold up. */
class TestSqlParseCache extends AnyFlatSpec with Matchers:

  private val patience = 60L

  "a slow parse" should "not hold up another statement" in {
    val started = new CountDownLatch(1)
    val finish = new CountDownLatch(1)
    def parse(text: String): Statement =
      if text.contains("slow") then
        started.countDown()
        val _ = finish.await(patience, TimeUnit.SECONDS)
      SqlParse.parse(text)
    val cache = new SqlParse.Cache(parse)
    val pool = Executors.newFixedThreadPool(2)
    try
      val slow = pool.submit(task(cache.load("select id from slow").toString))
      started.await(patience, TimeUnit.SECONDS) shouldBe true
      val other = pool.submit(task(cache.load("select id from other").toString))
      other.get(patience, TimeUnit.SECONDS) should include("other")
      slow.isDone shouldBe false
      finish.countDown()
      slow.get(patience, TimeUnit.SECONDS) should include("slow")
    finally
      finish.countDown()
      val _ = pool.shutdownNow()
  }

  "two threads that miss on one text" should "share one statement" in {
    val both = new CountDownLatch(2)
    def parse(text: String): Statement =
      both.countDown()
      val _ = both.await(patience, TimeUnit.SECONDS)
      SqlParse.parse(text)
    val cache = new SqlParse.Cache(parse)
    val pool = Executors.newFixedThreadPool(2)
    try
      val first = pool.submit(task(cache.load("select id from t")))
      val second = pool.submit(task(cache.load("select id from t")))
      val statement = first.get(patience, TimeUnit.SECONDS)
      second.get(patience, TimeUnit.SECONDS) should be theSameInstanceAs statement
      cache.count shouldBe 1
    finally
      val _ = pool.shutdownNow()
  }

  "the cache" should "drop the statement used least recently" in {
    val parsed = new java.util.concurrent.atomic.AtomicInteger
    def parse(text: String): Statement =
      val _ = parsed.incrementAndGet()
      SqlParse.parse(text)
    val cache = new SqlParse.Cache(parse)
    (0 to SqlParse.Capacity).foreach(n => cache.load(s"select id from t$n"))
    cache.count shouldBe SqlParse.Capacity
    val before = parsed.get
    val _ = cache.load(s"select id from t${SqlParse.Capacity}")
    parsed.get shouldBe before
    val _ = cache.load("select id from t0")
    parsed.get shouldBe before + 1
  }

  "a parse that runs out of time" should "say so" in {
    val nested = "select " + "(" * 200 + "id" + ")" * 200 + " from t"
    val failed = the[ScarletUserException] thrownBy {
      val _ = SqlParse.parse(nested, timeoutMillis = Some(0L))
    }
    failed.getMessage shouldBe "the statement did not parse within 0 ms"
  }

  private def task[A](body: => A): Callable[A] = () => body
