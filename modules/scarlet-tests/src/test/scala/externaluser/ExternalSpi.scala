package externaluser

import java.util.concurrent.atomic.AtomicReference

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{BroadcastId, JobScope, Partition, PartitionId, ShuffleId}
import com.ewoodbury.scarlet.runtime.api.ShuffleService.ShuffleData
import com.ewoodbury.scarlet.runtime.api.{BroadcastService, Partitioner, ShuffleService}

/**
 * SPI implementations written outside `com.ewoodbury.scarlet`. Implementing the kept SPI traits
 * `ShuffleService` and `BroadcastService` names `ShuffleId`, `PartitionId`, and `BroadcastId` in
 * method signatures and uses their companions to build and read ids, so those types must stay
 * public. The `releaseJob` contract names `JobScope`. The services track each dataset's partitions
 * and owning job rather than its records, so no casts are needed.
 */
private final class ExternalPartitioner extends Partitioner:
  def partition(key: Any, numPartitions: Int): Int =
    math.floorMod(key.hashCode, math.max(numPartitions, 1))

/** Keeps each shuffle's partition ids and the `JobScope` job that wrote it. */
private final class ExternalShuffleService extends ShuffleService:
  private val shuffles =
    new AtomicReference(Vector.empty[(ShuffleId, Option[Long], Set[PartitionId])])

  def partitionByKey[K, V](
      data: Seq[Partition[(K, V)]],
      numPartitions: Int,
      partitioner: Partitioner,
  ): ShuffleData[K, V] =
    ShuffleData(
      data.iterator
        .flatMap(_.data)
        .toSeq
        .groupBy(kv => PartitionId(partitioner.partition(kv._1, numPartitions))),
    )

  def write[K, V](shuffleData: ShuffleData[K, V]): ShuffleId =
    val id = ShuffleId(shuffles.get.size)
    val entry = (id, JobScope.current, shuffleData.partitionedData.keySet)
    val _ = shuffles.getAndUpdate(_ :+ entry)
    id

  def readPartition[K, V](id: ShuffleId, partitionId: PartitionId): Partition[(K, V)] =
    val _ = partitionId
    if shuffles.get.exists((storedId, _, _) => storedId == id) then Partition(Seq.empty[(K, V)])
    else throw new IllegalArgumentException(s"shuffle ${id.toInt} not found")

  def partitionCount(id: ShuffleId): Int =
    shuffles.get
      .collectFirst { case (storedId, _, parts) if storedId == id => parts.size }
      .getOrElse(0)

  def clear(): Unit = shuffles.set(Vector.empty)

  override def releaseJob(jobId: Long): Unit =
    val _ = shuffles.getAndUpdate(_.filterNot((_, owner, _) => owner.contains(jobId)))

  def storedCount: Int = shuffles.get.size

  def partitionsOf(id: ShuffleId): Set[PartitionId] =
    shuffles.get
      .collectFirst { case (storedId, _, parts) if storedId == id => parts }
      .getOrElse(Set.empty)

/** Keeps each broadcast's owning `JobScope` job. */
private final class ExternalBroadcastService extends BroadcastService:
  private val broadcasts = new AtomicReference(Vector.empty[(BroadcastId, Option[Long])])

  def broadcast[T](data: Seq[T]): BroadcastId =
    val id = BroadcastId(broadcasts.get.size)
    val _ = data.size
    val _ = broadcasts.getAndUpdate(_ :+ ((id, JobScope.current)))
    id

  def getBroadcast[T](id: BroadcastId): Seq[T] =
    if broadcasts.get.exists((storedId, _) => storedId == id) then Seq.empty[T]
    else throw new IllegalArgumentException(s"broadcast ${id.toInt} not found")

  def clear(): Unit = broadcasts.set(Vector.empty)

  override def releaseJob(jobId: Long): Unit =
    val _ = broadcasts.getAndUpdate(_.filterNot((_, owner) => owner.contains(jobId)))

  def storedCount: Int = broadcasts.get.size

class TestExternalSpi extends AnyFunSuite with Matchers:

  test("ShuffleService can be implemented outside the scarlet packages") {
    val service = new ExternalShuffleService
    val partitioned = service.partitionByKey(
      Seq(Partition(Seq("ada" -> 40L, "grace" -> 20L, "linus" -> 5L))),
      numPartitions = 2,
      partitioner = new ExternalPartitioner,
    )
    partitioned.partitionedData.values.map(_.size).sum shouldBe 3
    partitioned.partitionedData.keySet.foreach(id => (id.toInt >= 0 && id.toInt < 2) shouldBe true)

    val id = JobScope.using(7L)(service.write(partitioned))
    id.toInt shouldBe 0
    service.partitionCount(id) shouldBe partitioned.partitionedData.size
    service.partitionsOf(id) shouldBe partitioned.partitionedData.keySet
    service.readPartition[String, Long](id, PartitionId(0)).data.toSeq shouldBe Seq
      .empty[(String, Long)]

    val other = service.write(ShuffleData(Map(PartitionId(0) -> Seq("solo" -> 1L))))
    service.storedCount shouldBe 2
    service.releaseJob(7L)
    service.storedCount shouldBe 1
    service.partitionCount(other) shouldBe 1
    val _ =
      intercept[IllegalArgumentException](service.readPartition[String, Long](id, PartitionId(0)))
    service.clear()
    service.storedCount shouldBe 0
  }

  test("BroadcastService can be implemented outside the scarlet packages") {
    val service = new ExternalBroadcastService
    val id = JobScope.using(3L)(service.broadcast(Seq("a", "b")))
    id.toInt shouldBe 0
    service.storedCount shouldBe 1
    val kept = service.broadcast(Seq("c"))
    service.storedCount shouldBe 2
    service.releaseJob(3L)
    service.storedCount shouldBe 1
    val _ = intercept[IllegalArgumentException](service.getBroadcast[String](id))
    service.getBroadcast[String](kept) shouldBe Seq.empty[String]
    service.clear()
    service.storedCount shouldBe 0
  }
