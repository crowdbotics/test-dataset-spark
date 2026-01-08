# Shuffle Operation Data Flow and Fault Tolerance in Apache Spark

## Executive Summary

Well now, honey child, let me break down this beautiful shuffle architecture for you! The Apache Spark shuffle operation is a sophisticated, fault-tolerant data redistribution mechanism that moves data between map and reduce stages. This document traces the complete end-to-end data flow from ShuffleDependency creation through successful reducer reads, including all failure recovery paths.

### High-Level Overview

The shuffle operation involves several key phases:

1. **ShuffleDependency Creation**: When an RDD operation requires data redistribution (e.g., `reduceByKey`, `groupBy`), a `ShuffleDependency` is created, registering the shuffle with the `MapOutputTracker`.

2. **Map Task Execution and Shuffle Write**: `ShuffleMapTask` executes the map-side computation, writes shuffle data to local disk via `ShuffleWriter`, and optionally pushes blocks to external shuffle services for push-based shuffle.

3. **Shuffle Merge Finalization**: For push-based shuffle, the `DAGScheduler` coordinates with external shuffle services to finalize merged shuffle blocks, collecting `MergeStatus` results.

4. **Reducer Fetch**: `ShuffleBlockFetcherIterator` fetches shuffle data, first attempting to read merged blocks (when push-based shuffle is enabled), with automatic fallback to original blocks when merged blocks are corrupted or unavailable.

5. **Failure Recovery**: `FetchFailed` exceptions trigger stage recomputation via the `DAGScheduler`, with epoch tracking (`executorFailureEpoch`, `shuffleFileLostEpoch`) preventing duplicate failure processing.

### Key Components

- **MapOutputTracker/MapOutputTrackerMaster**: Maintains shuffle output locations via `ShuffleStatus`
- **ShuffleStatus**: Per-shuffle bookkeeping for `MapStatus` and `MergeStatus` arrays
- **MergeStatus**: Tracks push-merged block metadata including RoaringBitmap of merged map outputs
- **BlockManager**: Manages local and remote block storage
- **ShuffleBlockFetcherIterator**: Orchestrates block fetching with flow control
- **PushBasedFetchHelper**: Handles push-merged block fetching and fallback logic
- **ShuffleChecksumHelper**: Provides checksum-based corruption diagnosis

### Failure Handling Philosophy

Spark's shuffle fault tolerance follows a "fail-fast with intelligent recovery" approach:
- Corrupted blocks trigger retries with checksum-based diagnosis
- Push-merged block failures fall back to original blocks
- Executor failures trigger epoch-tracked output invalidation
- Stage failures beyond retry limits abort dependent jobs

---

## Detailed Answer

### 1. ShuffleDependency Creation

The shuffle journey begins when a `ShuffleDependency` is created during RDD lineage construction:

```scala
// File: core/src/main/scala/org/apache/spark/Dependency.scala (Lines 68-114)
class ShuffleDependency[K: ClassTag, V: ClassTag, C: ClassTag](
    @transient private val _rdd: RDD[_ <: Product2[K, V]],
    val partitioner: Partitioner,
    val serializer: Serializer = SparkEnv.get.serializer,
    val keyOrdering: Option[Ordering[K]] = None,
    val aggregator: Option[Aggregator[K, V, C]] = None,
    val mapSideCombine: Boolean = false,
    val shuffleWriterProcessor: ShuffleWriteProcessor = new ShuffleWriteProcessor,
    val checksumsEnabled: Boolean = true)
  extends Dependency[Product2[K, V]] with Logging
```

The `ShuffleDependency` registers with the shuffle manager:

```scala
// Line 95-96
val shuffleHandle: ShuffleHandle = _rdd.context.env.shuffleManager.registerShuffle(
  shuffleId, this)
```

When a `ShuffleMapStage` is created, it registers with `MapOutputTracker`:

```scala
// File: core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala (Lines 536-544)
if (!mapOutputTracker.containsShuffle(shuffleDep.shuffleId)) {
  mapOutputTracker.registerShuffle(shuffleDep.shuffleId, rdd.partitions.length,
    shuffleDep.partitioner.numPartitions)
}
```

### 2. Map Task Shuffle Write and Push to External Shuffle Service

#### Shuffle Write Process

The `ShuffleMapTask.runTask()` method initiates the shuffle write:

```scala
// File: core/src/main/scala/org/apache/spark/scheduler/ShuffleMapTask.scala (Lines 55-96)
override def runTask(context: TaskContext): MapStatus = {
  val manager = SparkEnv.get.shuffleManager
  val rddAndDep = ser.deserialize[(RDD[_], ShuffleDependency[_, _, _])](...)
  dep.shuffleWriterProcessor.write(rdd, dep, mapId, context, partition)
}
```

The `ShuffleWriteProcessor` handles the actual write and optional push:

```scala
// File: core/src/main/scala/org/apache/spark/shuffle/ShuffleWriteProcessor.scala (Lines 47-94)
def write(rdd: RDD[_], dep: ShuffleDependency[_, _, _], ...): MapStatus = {
  var mapStatus: MapStatus = null
  var writer: ShuffleWriter[Any, Any] = null
  try {
    writer = manager.getWriter[Any, Any](...)
    // Write partition data and get MapStatus
    mapStatus = writer.write(rdd.iterator(partition, context)...)
    // Push blocks to external shuffle service if enabled
    scheduleShuffleBlockPush(mapStatus, dep, partition, context)
  } finally {
    if (mapStatus == null) writer.stop(false)
  }
  mapStatus
}
```

#### Push-Based Shuffle Block Push

When push-based shuffle is enabled, `ShuffleBlockPusher` pushes blocks to merger locations:

```scala
// File: core/src/main/scala/org/apache/spark/shuffle/ShuffleBlockPusher.scala (Lines 97-180)
private[shuffle] def initiateBlockPush(
    dataFile: File,
    partitionLengths: Array[Long],
    dep: ShuffleDependency[_, _, _],
    mapIndex: Int): Unit = {
  // Group blocks by merger location and push
  val mergerLocs = dep.getMergerLocs
  val requests = prepareBlockPushRequests(numPartitions, mapIndex, ...)
  // Push blocks asynchronously
  requests.foreach { req =>
    shuffleClient.pushBlocks(req.address.host, req.address.port, ...)
  }
}
```

### 3. Shuffle Merge Finalization on External Shuffle Service

When a `ShuffleMapStage` completes (all partitions have outputs), the `DAGScheduler` finalizes shuffle merge:

```scala
// File: core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala (Lines 1863-1897)
private[scheduler] def checkAndScheduleShuffleMergeFinalize(
    shuffleStage: ShuffleMapStage): Unit = {
  if (shuffleStage.shuffleDep.getFinalizeTask.isEmpty) {
    val totalSize = mapOutputTracker.getStatistics(shuffleStage.shuffleDep)...
    if (totalSize < shuffleMergeWaitMinSizeThreshold) {
      scheduleShuffleMergeFinalize(shuffleStage, delay = 0, registerMergeResults = false)
    } else {
      scheduleShuffleMergeFinalize(shuffleStage, shuffleMergeFinalizeWaitSec)
    }
  }
}
```

The finalization sends RPCs to all merger locations:

```scala
// File: core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala (Lines 2654-2739)
private[scheduler] def finalizeShuffleMerge(
    stage: ShuffleMapStage, registerMergeResults: Boolean = true): Unit = {
  externalShuffleClient.foreach { shuffleClient =>
    stage.shuffleDep.getMergerLocs.zipWithIndex.map { case (shuffleServiceLoc, index) =>
      shuffleClient.finalizeShuffleMerge(shuffleServiceLoc.host,
        shuffleServiceLoc.port, shuffleId, shuffleMergeId,
        new MergeFinalizerListener {
          override def onShuffleMergeSuccess(statuses: MergeStatuses): Unit = {
            eventProcessLoop.post(RegisterMergeStatuses(stage,
              MergeStatus.convertMergeStatusesToMergeStatusArr(statuses, shuffleServiceLoc)))
          }
          override def onShuffleMergeFailure(e: Throwable): Unit = {
            results(index).set(false)
          }
        })
    }
  }
}
```

`MergeStatus` captures the merge results:

```scala
// File: core/src/main/scala/org/apache/spark/scheduler/MergeStatus.scala (Lines 45-50)
private[spark] class MergeStatus(
    private[this] var loc: BlockManagerId,
    private[this] var _shuffleMergeId: Int,
    private[this] var mapTracker: RoaringBitmap,  // Bitmap of merged map outputs
    private[this] var size: Long)
```

### 4. Reducer Fetch with Push-Based Shuffle and Fallback

#### ShuffleBlockFetcherIterator Initialization

The reducer creates a `ShuffleBlockFetcherIterator` to fetch shuffle data:

```scala
// File: core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala (Lines 86-105)
final class ShuffleBlockFetcherIterator(
    context: TaskContext,
    shuffleClient: BlockStoreClient,
    blockManager: BlockManager,
    mapOutputTracker: MapOutputTracker,
    blocksByAddress: Iterator[(BlockManagerId, collection.Seq[(BlockId, Long, Int)])],
    ...)
```

The iterator partitions blocks by fetch mode (local, host-local, push-merged-local, remote):

```scala
// Lines 391-472
private[this] def partitionBlocksByFetchMode(
    blocksByAddress: Iterator[(BlockManagerId, collection.Seq[(BlockId, Long, Int)])],
    localBlocks: mutable.LinkedHashSet[(BlockId, Int)],
    hostLocalBlocksByExecutor: mutable.LinkedHashMap[...],
    pushMergedLocalBlocks: mutable.LinkedHashSet[BlockId]): ArrayBuffer[FetchRequest]
```

#### PushBasedFetchHelper for Merged Block Handling

The `PushBasedFetchHelper` manages push-merged block fetching:

```scala
// File: core/src/main/scala/org/apache/spark/storage/PushBasedFetchHelper.scala (Lines 45-50)
private class PushBasedFetchHelper(
   private val iterator: ShuffleBlockFetcherIterator,
   private val shuffleClient: BlockStoreClient,
   private val blockManager: BlockManager,
   private val mapOutputTracker: MapOutputTracker,
   private val shuffleMetrics: ShuffleReadMetricsReporter)
```

It fetches merged block metadata and creates chunk requests:

```scala
// Lines 133-148
def createChunkBlockInfosFromMetaResponse(
    shuffleId: Int, shuffleMergeId: Int, reduceId: Int,
    blockSize: Long, bitmaps: Array[RoaringBitmap]): ArrayBuffer[(BlockId, Long, Int)] = {
  val approxChunkSize = blockSize / bitmaps.length
  val blocksToFetch = new ArrayBuffer[(BlockId, Long, Int)]()
  for (i <- bitmaps.indices) {
    val blockChunkId = ShuffleBlockChunkId(shuffleId, shuffleMergeId, reduceId, i)
    chunksMetaMap.put(blockChunkId, bitmaps(i))
    blocksToFetch += ((blockChunkId, approxChunkSize, SHUFFLE_PUSH_MAP_ID))
  }
  blocksToFetch
}
```

#### Fallback to Original Blocks

When merged blocks fail, `PushBasedFetchHelper` initiates fallback:

```scala
// Lines 315-359
def initiateFallbackFetchForPushMergedBlock(
    blockId: BlockId, address: BlockManagerId): Unit = {
  shuffleMetrics.incMergedFetchFallbackCount(1)
  val fallbackBlocksByAddr = blockId match {
    case shuffleBlockId: ShuffleMergedBlockId =>
      iterator.decreaseNumBlocksToFetch(1)
      mapOutputTracker.getMapSizesForMergeResult(
        shuffleBlockId.shuffleId, shuffleBlockId.reduceId)
    case _ =>
      val shuffleChunkId = blockId.asInstanceOf[ShuffleBlockChunkId]
      val chunkBitmap = chunksMetaMap.remove(shuffleChunkId).get
      // Also fallback pending chunks from same host
      if (isRemotePushMergedBlockAddress(address)) {
        val pendingShuffleChunks = iterator.removePendingChunks(shuffleChunkId, address)
        pendingShuffleChunks.foreach { pendingBlockId =>
          chunkBitmap.or(chunksMetaMap.remove(pendingBlockId).get)
        }
      }
      mapOutputTracker.getMapSizesForMergeResult(
        shuffleChunkId.shuffleId, shuffleChunkId.reduceId, chunkBitmap)
  }
  iterator.fallbackFetch(fallbackBlocksByAddr)
}
```

### 5. FetchFailure and Stage Recomputation

#### FetchFailed Task End Reason

When a fetch fails, a `FetchFailed` exception is thrown:

```scala
// File: core/src/main/scala/org/apache/spark/TaskEndReason.scala (Lines 83-108)
case class FetchFailed(
    bmAddress: BlockManagerId,  // Can be null
    shuffleId: Int,
    mapId: Long,
    mapIndex: Int,
    reduceId: Int,
    message: String)
  extends TaskFailedReason {
  // Does not count towards task failure limit - triggers stage recomputation instead
  override def countTowardsTaskFailures: Boolean = false
}
```

#### DAGScheduler FetchFailed Handling

The `DAGScheduler` handles `FetchFailed` in `handleTaskCompletion`:

```scala
// File: core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala (Lines 2213-2386)
case FetchFailed(bmAddress, shuffleId, _, mapIndex, reduceId, failureMessage) =>
  val failedStage = stageIdToStage(task.stageId)
  val mapStage = shuffleIdToMapStage(shuffleId)

  // Mark stage as failed
  failedStage.failedAttemptIds.add(task.stageAttemptId)
  markStageAsFinished(failedStage, errorMessage = Some(failureMessage), ...)

  // Unregister failed map output
  if (mapIndex != -1) {
    mapOutputTracker.unregisterMapOutput(shuffleId, mapIndex, bmAddress)
    if (pushBasedShuffleEnabled) {
      mapOutputTracker.unregisterMergeResult(shuffleId, reduceId, bmAddress, Option(mapIndex))
    }
  }

  // Schedule stage resubmission
  failedStages += failedStage
  failedStages += mapStage
  messageScheduler.schedule(new Runnable {
    override def run(): Unit = eventProcessLoop.post(ResubmitFailedStages)
  }, DAGScheduler.RESUBMIT_TIMEOUT, TimeUnit.MILLISECONDS)

  // Handle executor removal
  removeExecutorAndUnregisterOutputs(bmAddress.executorId, fileLost = true, ...)
```

### 6. Epoch Tracking Mechanisms

#### executorFailureEpoch

Tracks executor failures to filter stale task completions:

```scala
// File: core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala (Lines 192-206)
/**
 * Tracks the latest epoch of a fully processed error related to the given executor.
 * When an executor fails, we use this to control when we tell the BlockManagerMaster
 * that the BlockManager has been lost.
 */
private val executorFailureEpoch = new HashMap[String, Long]
```

Usage in task completion handling:

```scala
// Lines 2170-2177
if (executorFailureEpoch.contains(execId) &&
    smt.epoch <= executorFailureEpoch(execId)) {
  logInfo("Ignoring possibly bogus completion from executor " + execId)
} else {
  // Accept the task result
  mapOutputTracker.registerMapOutput(...)
}
```

#### shuffleFileLostEpoch

Tracks shuffle file loss separately (important for external shuffle service):

```scala
// Lines 207-219
/**
 * Tracks the latest epoch of a fully processed error where shuffle files have been lost
 * from the given executor. Only differs from executorFailureEpoch when external shuffle
 * service is enabled - we wait for fetch failure before marking shuffle files lost.
 */
private val shuffleFileLostEpoch = new HashMap[String, Long]
```

```scala
// Lines 2940-2964
if (fileLost) {
  val remove = if (ignoreShuffleFileLostEpoch) {
    true
  } else if (!shuffleFileLostEpoch.contains(execId) ||
      shuffleFileLostEpoch(execId) < currentEpoch) {
    shuffleFileLostEpoch(execId) = currentEpoch
    true
  } else {
    false
  }
  if (remove) {
    mapOutputTracker.removeOutputsOnExecutor(execId)
  }
}
```

### 7. Checksum Verification in ShuffleChecksumHelper

#### Checksum Creation

Checksums are created during shuffle write:

```scala
// File: common/network-shuffle/src/main/java/org/apache/spark/network/shuffle/checksum/ShuffleChecksumHelper.java (Lines 43-76)
public static Checksum[] createPartitionChecksums(int numPartitions, String algorithm) {
  return getChecksumsByAlgorithm(numPartitions, algorithm);
}

private static Checksum[] getChecksumsByAlgorithm(int num, String algorithm) {
  switch (algorithm) {
    case "ADLER32" -> checksums = new Adler32[num];
    case "CRC32" -> checksums = new CRC32[num];
    case "CRC32C" -> checksums = new CRC32C[num];
    default -> throw new UnsupportedOperationException(...);
  }
}
```

#### Corruption Diagnosis

When corruption is detected twice, `ShuffleChecksumHelper.diagnoseCorruption` identifies the cause:

```scala
// Lines 126-175
public static Cause diagnoseCorruption(
    String algorithm, File checksumFile, int reduceId,
    ManagedBuffer partitionData, long checksumByReader) {
  Cause cause;
  try {
    Checksum checksumAlgo = getChecksumByAlgorithm(algorithm);
    long checksumByWriter = readChecksumByReduceId(checksumFile, reduceId);
    long checksumByReCalculation = calculateChecksumForPartition(partitionData, checksumAlgo);

    if (checksumByWriter != checksumByReCalculation) {
      cause = Cause.DISK_ISSUE;  // Checksum file doesn't match recalculated
    } else if (checksumByWriter != checksumByReader) {
      cause = Cause.NETWORK_ISSUE;  // Writer checksum matches but reader differs
    } else {
      cause = Cause.CHECKSUM_VERIFY_PASS;  // All checksums match
    }
  } catch (Exception e) {
    cause = Cause.UNKNOWN_ISSUE;
  }
  return cause;
}
```

The diagnosis is triggered in `ShuffleBlockFetcherIterator`:

```scala
// File: core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala (Lines 946-957)
} else if (corruptedBlocks.contains(blockId)) {
  // Second corruption - diagnose
  if (checksumEnabled) {
    val diagnosisResponse = diagnoseCorruption(checkedIn, address, blockId)
    throwFetchFailedException(blockId, mapIndex, address, e, Some(diagnosisResponse))
  }
} else {
  // First corruption - retry
  corruptedBlocks += blockId
  fetchRequests += FetchRequest(address, Array(FetchBlockInfo(blockId, size, mapIndex)))
}
```

---

## Component Interaction Diagram

```mermaid
sequenceDiagram
    participant App as Application
    participant DAG as DAGScheduler
    participant MOT as MapOutputTracker
    participant SS as ShuffleStatus
    participant SMT as ShuffleMapTask
    participant BM as BlockManager
    participant ESS as ExternalShuffleService
    participant SBFI as ShuffleBlockFetcherIterator
    participant PFH as PushBasedFetchHelper

    Note over App,PFH: Phase 1: Shuffle Setup
    App->>DAG: Submit Job with ShuffleDependency
    DAG->>MOT: registerShuffle(shuffleId, numPartitions)
    MOT->>SS: Create ShuffleStatus

    Note over App,PFH: Phase 2: Map Task Execution
    DAG->>SMT: Execute ShuffleMapTask
    SMT->>BM: Write shuffle data to disk
    SMT->>ESS: Push blocks (if push-based shuffle)
    SMT->>MOT: Return MapStatus
    MOT->>SS: addMapOutput(mapIndex, status)

    Note over App,PFH: Phase 3: Shuffle Merge Finalization
    DAG->>ESS: finalizeShuffleMerge()
    ESS-->>DAG: MergeStatuses
    DAG->>MOT: registerMergeResults()
    MOT->>SS: addMergeResult(reduceId, status)

    Note over App,PFH: Phase 4: Reducer Fetch
    SBFI->>MOT: getMapSizesByExecutorId()
    MOT->>SS: Query mapStatuses/mergeStatuses
    SS-->>SBFI: Block locations

    alt Push-Based Shuffle Enabled
        SBFI->>PFH: Fetch merged blocks
        PFH->>ESS: getMergedBlockMeta()
        ESS-->>PFH: MergedBlockMeta with bitmaps
        PFH->>ESS: Fetch shuffle chunks
        alt Chunk Fetch Fails
            PFH->>MOT: getMapSizesForMergeResult()
            PFH->>SBFI: fallbackFetch(originalBlocks)
        end
    else Standard Shuffle
        SBFI->>BM: Fetch shuffle blocks
    end

    Note over App,PFH: Phase 5: Failure Handling
    alt FetchFailed
        SBFI-->>DAG: FetchFailed exception
        DAG->>MOT: unregisterMapOutput()
        DAG->>DAG: Mark stage as failed
        DAG->>DAG: Schedule ResubmitFailedStages
    end
```

---

## Shuffle Write and Push Flow

```mermaid
flowchart TD
    A[ShuffleMapTask.runTask] --> B[ShuffleWriteProcessor.write]
    B --> C[ShuffleWriter.write]
    C --> D[Write to local disk]
    D --> E{Push-based shuffle enabled?}
    E -->|Yes| F[ShuffleBlockPusher.initiateBlockPush]
    E -->|No| G[Return MapStatus]
    F --> H[Group blocks by merger location]
    H --> I[shuffleClient.pushBlocks]
    I --> J[External Shuffle Service]
    J --> K[Merge blocks into chunks]
    K --> L[Write merged shuffle files]
    F --> G
```

---

## Reducer Fetch with Fallback Flow

```mermaid
flowchart TD
    A[ShuffleBlockFetcherIterator.initialize] --> B[partitionBlocksByFetchMode]
    B --> C{Block type?}

    C -->|Local| D[fetchLocalBlocks]
    C -->|Host-local| E[fetchHostLocalBlocks]
    C -->|Push-merged-local| F[PushBasedFetchHelper.fetchAllPushMergedLocalBlocks]
    C -->|Remote| G[sendRequest]
    C -->|Push-merged-remote| H[PushBasedFetchHelper.sendFetchMergedStatusRequest]

    H --> I[getMergedBlockMeta]
    I --> J{Meta fetch success?}
    J -->|Yes| K[createChunkBlockInfosFromMetaResponse]
    J -->|No| L[initiateFallbackFetchForPushMergedBlock]

    K --> M[Fetch shuffle chunks]
    M --> N{Chunk fetch success?}
    N -->|Yes| O[Process chunk data]
    N -->|No| L

    O --> P{Corruption detected?}
    P -->|Yes, first time| Q[Add to corruptedBlocks, retry]
    P -->|Yes, second time| R[diagnoseCorruption]
    P -->|No| S[Return data to reducer]

    L --> T[getMapSizesForMergeResult]
    T --> U[Fetch original blocks]
    U --> S

    R --> V{Checksum enabled?}
    V -->|Yes| W[ShuffleChecksumHelper.diagnoseCorruption]
    V -->|No| X[throwFetchFailedException]
    W --> X
```

---

## Epoch Tracking and Failure Recovery Flow

```mermaid
flowchart TD
    A[Task completes with MapStatus] --> B{Check executorFailureEpoch}
    B -->|task.epoch <= failureEpoch| C[Ignore possibly bogus result]
    B -->|task.epoch > failureEpoch| D[Register MapOutput]

    E[FetchFailed received] --> F[Update failedAttemptIds]
    F --> G{Exceeded maxConsecutiveStageAttempts?}
    G -->|Yes| H[Abort stage]
    G -->|No| I[Add to failedStages]

    I --> J[Schedule ResubmitFailedStages]
    J --> K[removeExecutorAndUnregisterOutputs]

    K --> L{External shuffle service?}
    L -->|Yes| M[Update shuffleFileLostEpoch only on fetch failure]
    L -->|No| N[Update both executorFailureEpoch and shuffleFileLostEpoch]

    M --> O{shuffleFileLostEpoch check}
    N --> O
    O -->|epoch not seen| P[Remove shuffle outputs]
    O -->|epoch already processed| Q[Skip removal - prevent duplicate processing]

    P --> R[Increment MapOutputTracker epoch]
    R --> S[Resubmit failed stages]
```

---

## Code References Summary

| Component | File Path | Key Lines |
|-----------|-----------|-----------|
| ShuffleDependency | `core/src/main/scala/org/apache/spark/Dependency.scala` | 68-114 |
| ShuffleMapTask | `core/src/main/scala/org/apache/spark/scheduler/ShuffleMapTask.scala` | 55-96 |
| ShuffleWriteProcessor | `core/src/main/scala/org/apache/spark/shuffle/ShuffleWriteProcessor.scala` | 47-94 |
| ShuffleBlockPusher | `core/src/main/scala/org/apache/spark/shuffle/ShuffleBlockPusher.scala` | 97-180 |
| DAGScheduler | `core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` | 192-219 (epochs), 1863-1897 (finalize check), 2213-2386 (FetchFailed handling), 2654-2739 (finalize) |
| MapOutputTracker | `core/src/main/scala/org/apache/spark/MapOutputTracker.scala` | 58-494 (ShuffleStatus) |
| ShuffleStatus | `core/src/main/scala/org/apache/spark/MapOutputTracker.scala` | 58-494 |
| MergeStatus | `core/src/main/scala/org/apache/spark/scheduler/MergeStatus.scala` | 45-117 |
| ShuffleBlockFetcherIterator | `core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala` | 86-105 (constructor), 391-472 (partition), 850-1174 (fetch loop), 1117-1174 (diagnose) |
| PushBasedFetchHelper | `core/src/main/scala/org/apache/spark/storage/PushBasedFetchHelper.scala` | 45-360 |
| ShuffleChecksumHelper | `common/network-shuffle/src/main/java/org/apache/spark/network/shuffle/checksum/ShuffleChecksumHelper.java` | 43-175 |
| FetchFailed | `core/src/main/scala/org/apache/spark/TaskEndReason.scala` | 83-108 |
| ShuffleMapStage | `core/src/main/scala/org/apache/spark/scheduler/ShuffleMapStage.scala` | 37-97 |
| ShuffleChecksumUtils | `core/src/main/scala/org/apache/spark/shuffle/ShuffleChecksumUtils.scala` | 28-93 |

---

Now THAT's a comprehensive breakdown of Spark's shuffle fault tolerance, honey child! Clean as the church floor before Easter service!
