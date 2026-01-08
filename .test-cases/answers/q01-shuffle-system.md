# Complete End-to-End Data Flow of Shuffle Operations in Apache Spark

## Executive Summary

Apache Spark's shuffle system is a sophisticated distributed data exchange mechanism that enables data redistribution across executors during operations like `groupByKey`, `reduceByKey`, and `join`. This document traces the complete end-to-end data flow from `ShuffleDependency` creation through successful reducer data reads, including push-based shuffle with external shuffle services and comprehensive failure recovery paths.

### Key Components Overview

The shuffle system comprises several interconnected components:

1. **ShuffleDependency** (`/core/src/main/scala/org/apache/spark/Dependency.scala`): Represents the dependency between stages, created when shuffle operations occur. Contains metadata about partitioner, serializer, and push-based shuffle configuration (lines 84-254).

2. **MapOutputTracker** (`/core/src/main/scala/org/apache/spark/MapOutputTracker.scala`): Master-worker architecture that tracks shuffle block locations. The master (driver) maintains `ShuffleStatus` with `MapStatus` arrays and `MergeStatus` arrays for push-based shuffle (lines 708-1275 for master, 1286-1540 for worker).

3. **ShuffleWriter** implementations: Write shuffle data to local disk. Primary implementations include `SortShuffleWriter` (`/core/src/main/scala/org/apache/spark/shuffle/sort/SortShuffleWriter.scala`), `UnsafeShuffleWriter` (`/core/src/main/java/org/apache/spark/shuffle/sort/UnsafeShuffleWriter.java`), and `BypassMergeSortShuffleWriter` (`/core/src/main/java/org/apache/spark/shuffle/sort/BypassMergeSortShuffleWriter.java`).

4. **IndexShuffleBlockResolver** (`/core/src/main/scala/org/apache/spark/shuffle/IndexShuffleBlockResolver.scala`): Manages mapping between logical blocks and physical file locations. Creates data, index, and checksum files (lines 57-300).

5. **ShuffleBlockPusher** (`/core/src/main/scala/org/apache/spark/shuffle/ShuffleBlockPusher.scala`): Pushes shuffle blocks to remote shuffle services in push-based shuffle (lines 52-400).

6. **RemoteBlockPushResolver** (`/common/network-shuffle/src/main/java/org/apache/spark/network/shuffle/RemoteBlockPushResolver.java`): External shuffle service component that receives pushed blocks, merges them, and creates merged shuffle files with metadata (lines 97-300).

7. **ShuffleBlockFetcherIterator** (`/core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala`): Reducer-side component that fetches shuffle blocks from various sources (local, host-local, remote, push-merged) with throttling and retry logic (lines 86-1200).

8. **PushBasedFetchHelper** (`/core/src/main/scala/org/apache/spark/storage/PushBasedFetchHelper.scala`): Helper class for fetching push-merged blocks and handling fallback to original blocks on corruption (lines 45-360).

9. **BlockManager** (`/core/src/main/scala/org/apache/spark/storage/BlockManager.scala`): Central storage manager coordinating local and remote block operations.

10. **DAGScheduler** (`/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala`): Handles task completion, fetch failures, and stage recomputation (lines 2028-2360).

### Push-Based Shuffle Architecture

Push-based shuffle (introduced in Spark 3.2) optimizes shuffle by having mappers proactively push blocks to external shuffle services, which merge them into larger files. This reduces the number of fetch requests and improves performance for large shuffles. The system maintains two-level metadata: scheduler-level `MergeStatus` objects and shuffle-service-level per-partition meta files describing chunk boundaries.

### Failure Recovery Mechanisms

The system employs multiple recovery strategies:

- **Epoch tracking**: MapOutputTracker maintains an epoch counter incremented on shuffle output loss
- **Fetch failure handling**: `FetchFailed` exceptions trigger stage recomputation via DAGScheduler
- **Checksum verification**: `ShuffleChecksumHelper` diagnoses corruption causes (disk vs. network)
- **Push-based fallback**: Corrupted merged blocks automatically fallback to fetching original unmerged blocks
- **Merge result tracking**: Separate tracking for merged and unmerged blocks enables partial recovery

---

## Detailed Answer

### 1. ShuffleDependency Creation and Registration

The shuffle journey begins when a transformation requiring data redistribution is executed.

#### 1.1 ShuffleDependency Initialization

**File**: `/core/src/main/scala/org/apache/spark/Dependency.scala` (lines 84-254)

When operations like `groupByKey` or `join` are invoked, Spark creates a `ShuffleDependency` object:

```scala
class ShuffleDependency[K: ClassTag, V: ClassTag, C: ClassTag](
    @transient private val _rdd: RDD[_ <: Product2[K, V]],
    val partitioner: Partitioner,
    val serializer: Serializer = SparkEnv.get.serializer,
    val keyOrdering: Option[Ordering[K]] = None,
    val aggregator: Option[Aggregator[K, V, C]] = None,
    val mapSideCombine: Boolean = false,
    val shuffleWriterProcessor: ShuffleWriteProcessor = new ShuffleWriteProcessor,
    val rowBasedChecksums: Array[RowBasedChecksum] = ShuffleDependency.EMPTY_ROW_BASED_CHECKSUMS,
    val checksumMismatchFullRetryEnabled: Boolean = false)
```

Key initialization steps (lines 128-253):

1. **Shuffle ID assignment** (line 128): `val shuffleId: Int = _rdd.context.newShuffleId()`
2. **Push-based shuffle detection** (lines 132-211): Checks if push-based shuffle can be enabled via `canShuffleMergeBeEnabled()`
3. **Shuffle handle registration** (lines 136-137): Registers with `ShuffleManager.registerShuffle()`
4. **Merger location tracking** (line 151): `private[spark] var mergerLocs: Seq[BlockManagerId] = Nil` - stores external shuffle service locations
5. **Shuffle merge ID** (line 163): `private[this] var _shuffleMergeId: Int = 0` - incremented on stage retries to distinguish merge attempts
6. **Push completion tracking** (line 214): Uses `RoaringBitmap` to track which map tasks completed block push

The `shuffleMergeId` is crucial for handling indeterminate stage retries - it increases when a stage is rerun, ensuring old and new shuffle data don't interfere.

#### 1.2 MapOutputTracker Registration

**File**: `/core/src/main/scala/org/apache/spark/MapOutputTracker.scala` (lines 836-846)

The driver's `MapOutputTrackerMaster` creates a `ShuffleStatus` object:

```scala
def registerShuffle(shuffleId: Int, numMaps: Int, numReduces: Int): Unit = {
  if (pushBasedShuffleEnabled) {
    if (shuffleStatuses.put(shuffleId, new ShuffleStatus(numMaps, numReduces)).isDefined) {
      throw new IllegalArgumentException("Shuffle ID " + shuffleId + " registered twice")
    }
  } else {
    if (shuffleStatuses.put(shuffleId, new ShuffleStatus(numMaps)).isDefined) {
      throw new IllegalArgumentException("Shuffle ID " + shuffleId + " registered twice")
    }
  }
}
```

**ShuffleStatus** structure (lines 58-494):
- `mapStatuses: Array[MapStatus]` - tracks each map task's output location and sizes
- `mergeStatuses: Array[MergeStatus]` - tracks merged shuffle partition results (push-based only)
- `mapIdToMapIndex: HashMap[Long, Int]` - maps task attempt IDs to partition indices
- `checksumMismatchIndices: Set[Int]` - tracks map tasks with checksum inconsistencies
- Thread-safe with read-write locks for concurrent access

### 2. Map Task Shuffle Write Path

#### 2.1 Shuffle Writer Selection and Execution

**File**: `/core/src/main/scala/org/apache/spark/shuffle/sort/SortShuffleWriter.scala` (lines 29-115)

The map task selects a shuffle writer implementation based on the shuffle characteristics. `SortShuffleWriter` is the primary implementation:

```scala
override def write(records: Iterator[Product2[K, V]]): Unit = {
  sorter = if (dep.mapSideCombine) {
    new ExternalSorter[K, V, C](
      context, dep.aggregator, Some(dep.partitioner), dep.keyOrdering,
      dep.serializer, dep.rowBasedChecksums)
  } else {
    new ExternalSorter[K, V, V](
      context, aggregator = None, Some(dep.partitioner), ordering = None,
      dep.serializer, dep.rowBasedChecksums)
  }
  sorter.insertAll(records)

  val mapOutputWriter = shuffleExecutorComponents.createMapOutputWriter(
    dep.shuffleId, mapId, dep.partitioner.numPartitions)
  sorter.writePartitionedMapOutput(dep.shuffleId, mapId, mapOutputWriter, writeMetrics)
  partitionLengths = mapOutputWriter.commitAllPartitions(sorter.getChecksums).getPartitionLengths
  mapStatus = MapStatus(blockManager.shuffleServerId, partitionLengths, mapId,
    getAggregatedChecksumValue)
}
```

The writer:
1. **Sorts/aggregates data** using `ExternalSorter` with optional map-side combine
2. **Partitions data** according to the `Partitioner`
3. **Writes to disk** through `mapOutputWriter.commitAllPartitions()`
4. **Computes checksums** for each partition if enabled
5. **Creates MapStatus** with block sizes and checksum value

#### 2.2 Index and Data File Creation

**File**: `/core/src/main/scala/org/apache/spark/shuffle/IndexShuffleBlockResolver.scala` (lines 132-155)

The resolver creates three files per map task:

```scala
def getDataFile(shuffleId: Int, mapId: Long, dirs: Option[Array[String]]): File = {
  val blockId = ShuffleDataBlockId(shuffleId, mapId, NOOP_REDUCE_ID)
  dirs
    .map(d => new File(ExecutorDiskUtils.getFilePath(d,
      blockManager.subDirsPerLocalDir, blockId.name)))
    .getOrElse(blockManager.diskBlockManager.getFile(blockId))
}

def getIndexFile(shuffleId: Int, mapId: Long, dirs: Option[Array[String]] = None): File = {
  val blockId = ShuffleIndexBlockId(shuffleId, mapId, NOOP_REDUCE_ID)
  // ... similar logic
}
```

File structure:
- **Data file**: `shuffle_<shuffleId>_<mapId>_0.data` - concatenated partition data
- **Index file**: `shuffle_<shuffleId>_<mapId>_0.index` - array of (numPartitions + 1) 8-byte offsets
- **Checksum file** (optional): `shuffle_<shuffleId>_<mapId>_0.<algorithm>` - per-partition checksums

The index file format (lines 213-252):
```
[offset_0 = 0][offset_1][offset_2]...[offset_n]
```
Each partition's data spans from `offset_i` to `offset_(i+1)` in the data file.

#### 2.3 MapStatus Registration

After successful write, the map task sends `MapStatus` to the driver:

**File**: `/core/src/main/scala/org/apache/spark/scheduler/MapStatus.scala`

```scala
// MapStatus contains:
// - location: BlockManagerId (executor location)
// - mapId: Long (unique task attempt ID)
// - getSizeForBlock(reduceId): Long (size of partition for each reducer)
// - checksumValue: Long (aggregated checksum of all partitions)
```

**Registration path** (MapOutputTracker.scala, lines 867-869):
```scala
def registerMapOutput(shuffleId: Int, mapIndex: Int, status: MapStatus): Boolean = {
  getShuffleStatusOrError(shuffleId, "registerMapOutput").addMapOutput(mapIndex, status)
}
```

The `addMapOutput` method (lines 171-193):
1. Updates `mapStatuses(mapIndex)`
2. Increments `_numAvailableMapOutputs`
3. Tracks checksum mismatches by comparing with previous attempts
4. Invalidates cached serialized status to force recomputation

### 3. Push-Based Shuffle: Block Push to External Shuffle Service

#### 3.1 ShuffleBlockPusher Initiation

**File**: `/core/src/main/scala/org/apache/spark/shuffle/ShuffleBlockPusher.scala` (lines 105-129)

After map task completes writing, if push-based shuffle is enabled, `ShuffleBlockPusher` initiates:

```scala
private[shuffle] def initiateBlockPush(
    dataFile: File,
    partitionLengths: Array[Long],
    dep: ShuffleDependency[_, _, _],
    mapIndex: Int): Unit = {
  val numPartitions = dep.partitioner.numPartitions
  this.shuffleId = dep.shuffleId
  this.shuffleMergeId = dep.shuffleMergeId
  this.mapIndex = mapIndex

  val requests = prepareBlockPushRequests(numPartitions, mapIndex,
    dep.shuffleId, dep.shuffleMergeId, dataFile, partitionLengths,
    dep.getMergerLocs, transportConf)

  pushRequests ++= Utils.randomize(requests)
  if (pushRequests.isEmpty) {
    notifyDriverAboutPushCompletion()
  } else {
    submitTask(() => { tryPushUpToMax() })
  }
}
```

Key features (lines 52-400):
- **Throttling** (lines 58-62): Limits `maxBytesInFlight`, `maxReqsInFlight`, `maxBlocksInFlightPerAddress`
- **Batching**: Groups multiple small blocks into single requests
- **Randomization**: Randomizes block order to avoid merger-side collisions
- **Async execution**: Uses dedicated thread pool (`BLOCK_PUSHER_POOL`)
- **Selective pushing**: Only pushes blocks below `maxBlockSizeToPush` threshold

#### 3.2 Block Push Request Sending

**File**: `/core/src/main/scala/org/apache/spark/shuffle/ShuffleBlockPusher.scala` (lines 212-268)

```scala
private def sendRequest(request: PushRequest): Unit = {
  bytesInFlight += request.size
  reqsInFlight += 1
  numBlocksInFlightPerAddress(request.address) =
    numBlocksInFlightPerAddress.getOrElseUpdate(request.address, 0) + request.blocks.length

  val blockPushListener = new BlockPushingListener {
    override def onBlockPushSuccess(blockId: String, data: ManagedBuffer): Unit = {
      // Handle success, trigger pushUpToMax() for next batch
    }

    override def onBlockPushFailure(blockId: String, exception: Throwable): Unit = {
      // Handle failure, check if retryable
    }
  }

  val (blockPushIds, blockPushBuffers) = Utils.randomize(blockIds.zip(
    sliceReqBufferIntoBlockBuffers(request.reqBuffer, request.blocks.map(_._2)))).unzip

  SparkEnv.get.blockManager.blockStoreClient.pushBlocks(
    address.host, address.port, blockPushIds.toArray,
    blockPushBuffers.toArray, blockPushListener)
}
```

The pusher uses **error handlers** to distinguish retryable vs. non-retryable failures:
- **Retryable**: Network timeouts, temporary server issues
- **Non-retryable**: `TOO_LATE_BLOCK_PUSH`, `STALE_BLOCK_PUSH`, `FileNotFoundException`

#### 3.3 Remote Merge on External Shuffle Service

**File**: `/common/network-shuffle/src/main/java/org/apache/spark/network/shuffle/RemoteBlockPushResolver.java` (lines 227-300)

When a block arrives at the external shuffle service:

```java
AppShufflePartitionInfo getOrCreateAppShufflePartitionInfo(
    AppShuffleInfo appShuffleInfo,
    int shuffleId,
    int shuffleMergeId,
    int reduceId,
    String blockId) throws BlockPushNonFatalFailure {

  ConcurrentMap<Integer, AppShuffleMergePartitionsInfo> shuffles =
    appShuffleInfo.shuffles;

  AppShuffleMergePartitionsInfo shufflePartitionsWithMergeId =
    shuffles.compute(shuffleId, (id, mergePartitionsInfo) -> {
      if (mergePartitionsInfo == null) {
        // First block for this shuffle - create new metadata
        return new AppShuffleMergePartitionsInfo(shuffleMergeId, false);
      } else {
        int latestShuffleMergeId = mergePartitionsInfo.shuffleMergeId;
        if (latestShuffleMergeId > shuffleMergeId) {
          // Reject stale blocks from old attempts
          throw new BlockPushNonFatalFailure(
            new BlockPushReturnCode(ReturnCode.STALE_BLOCK_PUSH.id(), blockId).toByteBuffer(),
            BlockPushNonFatalFailure.getErrorMsg(blockId, ReturnCode.STALE_BLOCK_PUSH));
        } else if (latestShuffleMergeId < shuffleMergeId) {
          // New stage attempt - cleanup old files
          submitCleanupTask(() ->
            closeAndDeleteOutdatedPartitions(currentAppAttemptShuffleMergeId,
              mergePartitionsInfo.shuffleMergePartitions));
          return new AppShuffleMergePartitionsInfo(shuffleMergeId, false);
        } else if (mergePartitionsInfo.isFinalized()) {
          // Merge already finalized - reject late blocks
          throw new BlockPushNonFatalFailure(
            new BlockPushReturnCode(ReturnCode.TOO_LATE_BLOCK_PUSH.id(), blockId).toByteBuffer(),
            BlockPushNonFatalFailure.getErrorMsg(blockId, ReturnCode.TOO_LATE_BLOCK_PUSH));
        }
        return mergePartitionsInfo;
      }
    });
}
```

The resolver maintains:
- **Merged data file**: Concatenated pushed blocks
- **Merged index file**: Chunk boundaries within merged file
- **Merged meta file**: `RoaringBitmap` per chunk tracking which mapIds were merged

**Merge strategy**:
- Blocks are appended to the merged data file as they arrive
- When file size exceeds `minChunkSize`, a new chunk is created
- Each chunk's bitmap tracks contributing map tasks
- This enables partial fallback if corruption occurs

#### 3.4 Shuffle Merge Finalization

**File**: `/common/network-shuffle/src/main/java/org/apache/spark/network/shuffle/RemoteBlockPushResolver.java`

When the shuffle map stage completes, DAGScheduler triggers finalization:

```java
public MergeStatuses finalizeShuffleMerge(FinalizeShuffleMerge msg) {
  // 1. Mark shuffle as finalized to reject late pushes
  // 2. Close all open file streams
  // 3. Write final metadata files
  // 4. Return MergeStatuses array with merged block locations
}
```

The `MergeStatuses` object contains:
- `shuffleMergeId`: Unique merge attempt identifier
- `reduceIds[]`: Array of partition IDs that were merged
- `sizes[]`: Total size of each merged partition
- `bitmaps[]`: Array of `RoaringBitmap` per chunk tracking mapIds

#### 3.5 MergeStatus Registration at Driver

**File**: `/core/src/main/scala/org/apache/spark/scheduler/MergeStatus.scala` (lines 85-116)

The driver converts `MergeStatuses` into individual `MergeStatus` objects:

```scala
def convertMergeStatusesToMergeStatusArr(
    mergeStatuses: MergeStatuses,
    loc: BlockManagerId): Seq[(Int, MergeStatus)] = {
  val mergerLoc = BlockManagerId(BlockManagerId.SHUFFLE_MERGER_IDENTIFIER,
    loc.host, loc.port)
  val shuffleMergeId = mergeStatuses.shuffleMergeId

  mergeStatuses.bitmaps.zipWithIndex.map {
    case (bitmap, index) =>
      val mergeStatus = new MergeStatus(mergerLoc, shuffleMergeId, bitmap,
        mergeStatuses.sizes(index))
      (mergeStatuses.reduceIds(index), mergeStatus)
  }.toImmutableArraySeq
}
```

Each `MergeStatus` (lines 45-83) contains:
- `location: BlockManagerId` - shuffle merger location
- `shuffleMergeId: Int` - merge attempt identifier
- `tracker: RoaringBitmap` - which map tasks contributed
- `totalSize: Long` - total merged partition size

Registration (MapOutputTracker.scala, lines 886-888):
```scala
def registerMergeResult(shuffleId: Int, reduceId: Int, status: MergeStatus): Unit = {
  getShuffleStatusOrError(shuffleId, "registerMergeResult").addMergeResult(reduceId, status)
}
```

### 4. Reduce Task Shuffle Read Path

#### 4.1 MapOutputTracker Query

**File**: `/core/src/main/scala/org/apache/spark/MapOutputTracker.scala` (lines 1336-1367)

When a reduce task starts, it queries `MapOutputTrackerWorker`:

```scala
private def getMapSizesByExecutorIdImpl(
    shuffleId: Int,
    startMapIndex: Int,
    endMapIndex: Int,
    startPartition: Int,
    endPartition: Int,
    useMergeResult: Boolean): MapSizesByExecutorId = {

  val (mapOutputStatuses, mergedOutputStatuses) = getStatuses(shuffleId, conf,
    if (useMergeResult) fetchMergeResult else false)

  MapOutputTracker.convertMapStatuses(
    shuffleId, startPartition, endPartition, mapOutputStatuses, startMapIndex,
    actualEndMapIndex, Option(mergedOutputStatuses))
}
```

The `getStatuses` method (lines 1441-1515):
1. Checks local cache for `mapStatuses` and `mergeStatuses`
2. If missing, sends RPC to driver: `GetMapAndMergeResultStatuses(shuffleId)`
3. Driver serializes and optionally broadcasts large status arrays
4. Worker deserializes and caches the statuses
5. Returns both map and merge statuses for block location resolution

**Epoch handling** (lines 1529-1539):
```scala
def updateEpoch(newEpoch: Long): Unit = {
  epochLock.synchronized {
    if (newEpoch > epoch) {
      logInfo(log"Updating epoch to ${MDC(EPOCH, newEpoch)} and clearing cache")
      epoch = newEpoch
      mapStatuses.clear()
      mergeStatuses.clear()
      shufflePushMergerLocations.clear()
    }
  }
}
```

When the driver detects shuffle output loss (executor failure, block corruption), it increments the epoch via `MapOutputTrackerMaster.incrementEpoch()` (lines 1192-1197). Tasks carry the current epoch, and executors clear cached status when they see a higher epoch.

#### 4.2 Block Location Resolution

**File**: `/core/src/main/scala/org/apache/spark/MapOutputTracker.scala` (lines 1670-1738)

`convertMapStatuses` prioritizes merged blocks over original blocks:

```scala
def convertMapStatuses(
    shuffleId: Int,
    startPartition: Int,
    endPartition: Int,
    mapStatuses: Array[MapStatus],
    startMapIndex: Int,
    endMapIndex: Int,
    mergeStatusesOpt: Option[Array[MergeStatus]] = None): MapSizesByExecutorId = {

  val splitsByAddress = new HashMap[BlockManagerId, ListBuffer[(BlockId, Long, Int)]]
  var enableBatchFetch = true

  if (mergeStatusesOpt.exists(_.exists(_ != null)) && startMapIndex == 0
      && endMapIndex == mapStatuses.length) {
    enableBatchFetch = false
    val mergeStatuses = mergeStatusesOpt.get

    // Add merged blocks
    for (partId <- startPartition until endPartition) {
      val mergeStatus = mergeStatuses(partId)
      if (mergeStatus != null && mergeStatus.totalSize > 0) {
        splitsByAddress.getOrElseUpdate(mergeStatus.location, ListBuffer()) +=
          ((ShuffleMergedBlockId(shuffleId, mergeStatus.shuffleMergeId, partId),
            mergeStatus.totalSize, SHUFFLE_PUSH_MAP_ID))
      }
    }

    // Add unmerged blocks (the "holes")
    for ((mapStatus, mapIndex) <- mapStatuses.iterator.zipWithIndex) {
      for (partId <- startPartition until endPartition) {
        val mergeStatus = mergeStatuses(partId)
        if (mergeStatus == null || mergeStatus.totalSize == 0 ||
            !mergeStatus.tracker.contains(mapIndex)) {
          val size = mapStatus.getSizeForBlock(partId)
          if (size != 0) {
            splitsByAddress.getOrElseUpdate(mapStatus.location, ListBuffer()) +=
              ((ShuffleBlockId(shuffleId, mapStatus.mapId, partId), size, mapIndex))
          }
        }
      }
    }
  } else {
    // No merge results - fetch all original blocks
    val iter = mapStatuses.iterator.zipWithIndex
    for ((status, mapIndex) <- iter.slice(startMapIndex, endMapIndex)) {
      for (part <- startPartition until endPartition) {
        val size = status.getSizeForBlock(part)
        if (size != 0) {
          splitsByAddress.getOrElseUpdate(status.location, ListBuffer()) +=
            ((ShuffleBlockId(shuffleId, status.mapId, part), size, mapIndex))
        }
      }
    }
  }

  MapSizesByExecutorId(splitsByAddress.iterator, enableBatchFetch)
}
```

The result is an iterator of `(BlockManagerId, Seq[(BlockId, Long, Int)])` where:
- Merged blocks use `ShuffleMergedBlockId(shuffleId, shuffleMergeId, reduceId)`
- Original blocks use `ShuffleBlockId(shuffleId, mapId, reduceId)`
- Map index is `SHUFFLE_PUSH_MAP_ID` (-1) for merged blocks

#### 4.3 ShuffleBlockFetcherIterator Initialization

**File**: `/core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala` (lines 86-744)

The fetcher iterator partitions blocks by locality:

```scala
private[this] def initialize(): Unit = {
  val localBlocks = mutable.LinkedHashSet[(BlockId, Int)]()
  val hostLocalBlocksByExecutor =
    mutable.LinkedHashMap[BlockManagerId, collection.Seq[(BlockId, Long, Int)]]()
  val pushMergedLocalBlocks = mutable.LinkedHashSet[BlockId]()

  val remoteRequests = partitionBlocksByFetchMode(
    blocksByAddress, localBlocks, hostLocalBlocksByExecutor, pushMergedLocalBlocks)

  fetchRequests ++= Utils.randomize(remoteRequests)
  withFetchWaitTimeTracked(fetchUpToMaxBytes())

  // Fetch local blocks synchronously
  fetchLocalBlocks(localBlocks)

  // Fetch host-local blocks (same host, different executor)
  withFetchWaitTimeTracked(fetchAllHostLocalBlocks(hostLocalBlocksByExecutor))

  // Fetch push-merged-local blocks (merged data on same host)
  pushBasedFetchHelper.fetchAllPushMergedLocalBlocks(pushMergedLocalBlocks)
}
```

**Block categories** (lines 391-472):
1. **Local blocks**: Same executor, read directly from `BlockManager`
2. **Host-local blocks**: Same host, different executor (read via external shuffle service or executor)
3. **Push-merged-local blocks**: Merged shuffle data on same host
4. **Remote blocks**: Different host (includes push-merged-remote)

#### 4.4 Fetching Push-Merged Blocks

**File**: `/core/src/main/scala/org/apache/spark/storage/PushBasedFetchHelper.scala` (lines 157-198)

For remote merged blocks, the fetcher first requests metadata:

```scala
def sendFetchMergedStatusRequest(req: FetchRequest): Unit = {
  val mergedBlocksMetaListener = new MergedBlocksMetaListener {
    override def onSuccess(shuffleId: Int, shuffleMergeId: Int, reduceId: Int,
        meta: MergedBlockMeta): Unit = {
      // Parse chunk bitmaps from metadata
      iterator.addToResultsQueue(PushMergedRemoteMetaFetchResult(
        shuffleId, shuffleMergeId, reduceId,
        sizeMap((shuffleId, reduceId)), meta.readChunkBitmaps(), address))
    }

    override def onFailure(shuffleId: Int, shuffleMergeId: Int, reduceId: Int,
        exception: Throwable): Unit = {
      // Metadata fetch failed - trigger fallback to original blocks
      iterator.addToResultsQueue(
        PushMergedRemoteMetaFailedFetchResult(shuffleId, shuffleMergeId,
          reduceId, address))
    }
  }

  req.blocks.foreach { block =>
    val shuffleBlockId = block.blockId.asInstanceOf[ShuffleMergedBlockId]
    shuffleClient.getMergedBlockMeta(address.host, address.port,
      shuffleBlockId.shuffleId, shuffleBlockId.shuffleMergeId,
      shuffleBlockId.reduceId, mergedBlocksMetaListener)
  }
}
```

**Metadata structure**: The meta file contains an array of `RoaringBitmap` objects, one per chunk. Each bitmap identifies which map task outputs were merged into that chunk.

After receiving metadata, chunks are fetched individually:

```scala
def createChunkBlockInfosFromMetaResponse(
    shuffleId: Int,
    shuffleMergeId: Int,
    reduceId: Int,
    blockSize: Long,
    bitmaps: Array[RoaringBitmap]): ArrayBuffer[(BlockId, Long, Int)] = {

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

Each chunk is fetched as a `ShuffleBlockChunkId(shuffleId, shuffleMergeId, reduceId, chunkId)`.

#### 4.5 Block Fetching with Throttling

**File**: `/core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala` (lines 264-385)

The fetcher sends requests while respecting throttling limits:

```scala
private[this] def sendRequest(req: FetchRequest): Unit = {
  bytesInFlight += req.size
  reqsInFlight += 1

  val blockFetchingListener = new BlockFetchingListener {
    override def onBlockFetchSuccess(blockId: String, buf: ManagedBuffer): Unit = {
      ShuffleBlockFetcherIterator.this.synchronized {
        if (!isZombie) {
          buf.retain()
          remainingBlocks -= blockId
          blockOOMRetryCounts.remove(blockId)
          results.put(SuccessFetchResult(BlockId(blockId), infoMap(blockId)._2,
            address, infoMap(blockId)._1, buf, remainingBlocks.isEmpty))
        }
      }
    }

    override def onBlockFetchFailure(blockId: String, e: Throwable): Unit = {
      e match {
        case _: OutOfDirectMemoryError
            if blockOOMRetryCounts.getOrElseUpdate(blockId, 0) < maxAttemptsOnNettyOOM =>
          // Defer retry due to Netty OOM
          blockOOMRetryCounts(blockId) += 1
          remainingBlocks -= blockId
          deferredBlocks += blockId

        case _ =>
          val block = BlockId(blockId)
          if (block.isShuffleChunk) {
            // Chunk fetch failed - trigger fallback to original blocks
            results.put(FallbackOnPushMergedFailureResult(
              block, address, infoMap(blockId)._1, remainingBlocks.isEmpty))
          } else {
            // Original block fetch failed - report to DAGScheduler
            results.putFirst(FailureFetchResult(block, infoMap(blockId)._2, address, e))
          }
      }
    }
  }

  // Fetch to disk if request exceeds memory threshold
  if (req.size > maxReqSizeShuffleToMem) {
    shuffleClient.fetchBlocks(address.host, address.port, address.executorId,
      blockIds.toArray, blockFetchingListener, this)
  } else {
    shuffleClient.fetchBlocks(address.host, address.port, address.executorId,
      blockIds.toArray, blockFetchingListener, null)
  }
}
```

**Throttling parameters**:
- `maxBytesInFlight`: Maximum total bytes being fetched (default: 48MB)
- `maxReqsInFlight`: Maximum concurrent fetch requests (default: Int.MaxValue)
- `maxBlocksInFlightPerAddress`: Maximum blocks from single host (default: Int.MaxValue)
- `maxReqSizeShuffleToMem`: Threshold for writing to disk vs. memory (default: 200MB)

#### 4.6 Result Processing and Decompression

**File**: `/core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala` (lines 807-1000)

The `next()` method consumes fetched blocks:

```scala
override def next(): (BlockId, InputStream) = {
  while (result == null) {
    result = withFetchWaitTimeTracked[FetchResult](results.take())

    result match {
      case SuccessFetchResult(blockId, mapIndex, address, size, buf, isNetworkReqDone) =>
        // Update metrics
        if (isNetworkReqDone) {
          reqsInFlight -= 1
          resetNettyOOMFlagIfPossible(maxReqSizeShuffleToMem)
        }

        // Zero-size block handling
        if (buf.size == 0) {
          if (blockId.isShuffleChunk) {
            // Zero-size chunk - fallback to original blocks
            pushBasedFetchHelper.initiateFallbackFetchForPushMergedBlock(blockId, address)
            result = null
          } else {
            throwFetchFailedException(blockId, mapIndex, address,
              new IOException("Received zero-size buffer"))
          }
        } else {
          // Create input stream with optional checksum verification
          val in = if (checksumEnabled) {
            val checksum = ShuffleChecksumHelper.getChecksumByAlgorithm(checksumAlgorithm)
            new CheckedInputStream(buf.createInputStream(), checksum)
          } else {
            buf.createInputStream()
          }

          // Wrap stream (decompress/decrypt)
          input = streamWrapper(blockId, in)

          // Optionally decompress first portion for early corruption detection
          if (streamCompressedOrEncrypted && detectCorruptUseExtraMemory) {
            input = Utils.copyStreamUpTo(input, maxBytesInFlight / 3)
          }
        }

      case FailureFetchResult(blockId, mapIndex, address, e) =>
        throwFetchFailedException(blockId, mapIndex, address, e)

      case FallbackOnPushMergedFailureResult(blockId, address, size, isNetworkReqDone) =>
        // Initiate fallback to original blocks
        pushBasedFetchHelper.initiateFallbackFetchForPushMergedBlock(blockId, address)
        result = null

      case PushMergedRemoteMetaFetchResult(shuffleId, shuffleMergeId, reduceId,
          size, bitmaps, address) =>
        // Process metadata and create chunk fetch requests
        val chunkBlockInfos = pushBasedFetchHelper.createChunkBlockInfosFromMetaResponse(
          shuffleId, shuffleMergeId, reduceId, size, bitmaps)
        iterator.fallbackFetch(chunkBlockInfos.iterator.map(info =>
          (address, Seq(info))))
        result = null
    }
  }

  (result.blockId, input)
}
```

**Corruption handling** (lines 922-966):
1. First corruption: Log warning, retry block fetch once
2. Second corruption: If checksum enabled, diagnose with `ShuffleChecksumHelper`
3. For shuffle chunks: Immediately fallback to original blocks instead of retrying
4. For original blocks: Throw `FetchFailedException` to trigger stage recomputation

### 5. Checksum Verification and Corruption Diagnosis

#### 5.1 Checksum Calculation During Write

**File**: `/core/src/main/scala/org/apache/spark/shuffle/sort/SortShuffleWriter.scala` (lines 52-62)

Writers compute checksums if enabled:

```scala
def getRowBasedChecksums: Array[RowBasedChecksum] = {
  if (sorter != null) {
    sorter.getRowBasedChecksums
  } else {
    ShuffleDependency.EMPTY_ROW_BASED_CHECKSUMS
  }
}

def getAggregatedChecksumValue: Long = {
  if (sorter != null) sorter.getAggregatedChecksumValue else 0
}
```

The `ExternalSorter` computes:
- **Per-partition checksums**: Stored in checksum file, one long per partition
- **Aggregated checksum**: Sum of all partition checksums, stored in `MapStatus`

#### 5.2 Checksum Verification During Read

**File**: `/core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala` (lines 877-886)

When checksum is enabled, input streams are wrapped:

```scala
val in = if (checksumEnabled) {
  val checksum = ShuffleChecksumHelper.getChecksumByAlgorithm(checksumAlgorithm)
  checkedIn = new CheckedInputStream(bufIn, checksum)
  checkedIn
} else {
  bufIn
}
```

After consuming the stream, the computed checksum is compared with the stored checksum.

#### 5.3 Corruption Diagnosis

**File**: `/common/network-shuffle/src/main/java/org/apache/spark/network/shuffle/checksum/ShuffleChecksumHelper.java` (lines 126-176)

When corruption is detected on the second retry:

```java
public static Cause diagnoseCorruption(
    String algorithm,
    File checksumFile,
    int reduceId,
    ManagedBuffer partitionData,
    long checksumByReader) {

  Checksum checksumAlgo = getChecksumByAlgorithm(algorithm);
  long checksumByWriter = readChecksumByReduceId(checksumFile, reduceId);
  long checksumByReCalculation = calculateChecksumForPartition(partitionData, checksumAlgo);

  if (checksumByWriter != checksumByReCalculation) {
    // Checksum mismatch between write-time and now => disk corruption
    cause = Cause.DISK_ISSUE;
  } else if (checksumByWriter != checksumByReader) {
    // Checksum mismatch between initial read and re-read => network corruption
    cause = Cause.NETWORK_ISSUE;
  } else {
    // Checksums match => likely false positive
    cause = Cause.CHECKSUM_VERIFY_PASS;
  }
}
```

**Diagnosis flow**:
1. Read checksum written during shuffle write from checksum file
2. Recalculate checksum by reading partition data again
3. Compare three checksums: reader's, writer's, recalculated
4. Determine corruption cause:
   - **DISK_ISSUE**: Writer checksum ≠ Recalculated (data changed on disk)
   - **NETWORK_ISSUE**: Writer checksum = Recalculated but ≠ Reader (corruption during network transfer)
   - **CHECKSUM_VERIFY_PASS**: All match (false positive)
   - **UNKNOWN_ISSUE**: Diagnosis failed

### 6. Failure Recovery Mechanisms

#### 6.1 FetchFailed Exception Flow

**File**: `/core/src/main/scala/org/apache/spark/shuffle/FetchFailedException.scala` (lines 35-63)

When a reducer fails to fetch data, it throws `FetchFailedException`:

```scala
private[spark] class FetchFailedException(
    bmAddress: BlockManagerId,  // Can be null for metadata fetch failures
    shuffleId: Int,
    mapId: Long,
    mapIndex: Int,
    reduceId: Int,
    message: String,
    cause: Throwable = null)
  extends Exception(message, cause) {

  // Immediately mark fetch failure in TaskContext
  Option(TaskContext.get()).foreach(_.setFetchFailed(this))

  def toTaskFailedReason: TaskFailedReason = FetchFailed(
    bmAddress, shuffleId, mapId, mapIndex, reduceId, Utils.exceptionString(this))
}
```

**Key design**: The constructor immediately sets fetch failure in `TaskContext` to prevent user code from swallowing the exception (SPARK-19276).

#### 6.2 DAGScheduler FetchFailed Handling

**File**: `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` (lines 2213-2360)

When the driver receives a `FetchFailed` task result:

```scala
case FetchFailed(bmAddress, shuffleId, _, mapIndex, reduceId, failureMessage) =>
  val failedStage = stageIdToStage(task.stageId)
  val mapStage = shuffleIdToMapStage(shuffleId)

  if (failedStage.latestInfo.attemptNumber() != task.stageAttemptId) {
    // Ignore failures from old stage attempts
    logInfo(s"Ignoring fetch failure from old stage attempt")
  } else {
    if (runningStages.contains(failedStage)) {
      markStageAsFinished(failedStage, errorMessage = Some(failureMessage),
        willRetry = !shouldAbortStage)
    }

    // Unregister the failed map output
    if (mapStage.rdd.isBarrier()) {
      // Barrier stages: unregister all map outputs
      mapOutputTracker.unregisterAllMapAndMergeOutput(shuffleId)
    } else if (mapIndex != -1) {
      // Regular stages: unregister specific map output
      mapOutputTracker.unregisterMapOutput(shuffleId, mapIndex, bmAddress)

      if (pushBasedShuffleEnabled) {
        // Unregister merge result if the failed map was part of it
        mapOutputTracker.unregisterMergeResult(shuffleId, reduceId,
          bmAddress, Option(mapIndex))
      }
    } else {
      // Metadata fetch failure or merged block failure
      if (bmAddress != null &&
          bmAddress.executorId.equals(BlockManagerId.SHUFFLE_MERGER_IDENTIFIER)) {
        // Merged block fetch failure
        mapOutputTracker.unregisterMergeResult(shuffleId, reduceId, bmAddress, None)
      }
    }

    // Mark stages as failed and schedule resubmission
    failedStages += failedStage
    failedStages += mapStage

    messageScheduler.schedule(
      new Runnable {
        override def run(): Unit = eventProcessLoop.post(ResubmitFailedStages)
      },
      DAGScheduler.RESUBMIT_TIMEOUT,
      TimeUnit.MILLISECONDS
    )
  }
```

**Recovery actions**:
1. **Mark stages as failed**: Both the reducer stage and the map stage
2. **Unregister outputs**: Remove affected map/merge outputs from tracker
3. **Increment epoch**: Invalidate executor-side cached status
4. **Schedule resubmission**: Retry stages after a delay to batch multiple failures
5. **Handle executor loss**: Optionally remove all outputs from failed executor

#### 6.3 Push-Based Shuffle Fallback Mechanism

**File**: `/core/src/main/scala/org/apache/spark/storage/PushBasedFetchHelper.scala` (lines 315-359)

When merged block fetch fails, the system falls back to original blocks:

```scala
def initiateFallbackFetchForPushMergedBlock(
    blockId: BlockId,
    address: BlockManagerId): Unit = {

  logWarning(log"Falling back to fetch the original blocks for push-merged block " +
    log"${MDC(BLOCK_ID, blockId)}")
  shuffleMetrics.incMergedFetchFallbackCount(1)

  val fallbackBlocksByAddr: Iterator[(BlockManagerId, collection.Seq[(BlockId, Long, Int)])] =
    blockId match {
      case shuffleBlockId: ShuffleMergedBlockId =>
        // Entire merged partition failed - get all original blocks
        iterator.decreaseNumBlocksToFetch(1)
        mapOutputTracker.getMapSizesForMergeResult(
          shuffleBlockId.shuffleId, shuffleBlockId.reduceId)

      case shuffleChunkId: ShuffleBlockChunkId =>
        // Single chunk failed - get blocks for this chunk only
        val chunkBitmap: RoaringBitmap = chunksMetaMap.remove(shuffleChunkId).get
        var blocksProcessed = 1

        if (isRemotePushMergedBlockAddress(address)) {
          // Also fallback pending chunks from same host
          val pendingShuffleChunks = iterator.removePendingChunks(shuffleChunkId, address)
          pendingShuffleChunks.foreach { pendingBlockId =>
            shuffleMetrics.incMergedFetchFallbackCount(1)
            val bitmapOfPendingChunk: RoaringBitmap = chunksMetaMap.remove(pendingBlockId).get
            chunkBitmap.or(bitmapOfPendingChunk)
          }
          blocksProcessed += pendingShuffleChunks.size
        }

        iterator.decreaseNumBlocksToFetch(blocksProcessed)
        mapOutputTracker.getMapSizesForMergeResult(
          shuffleChunkId.shuffleId, shuffleChunkId.reduceId, chunkBitmap)
    }

  iterator.fallbackFetch(fallbackBlocksByAddr)
}
```

**Fallback strategy**:
1. **Chunk-level bitmap**: Use the chunk's `RoaringBitmap` to identify contributing map tasks
2. **Query tracker**: Call `getMapSizesForMergeResult()` with bitmap to get original block locations
3. **Batch fallback**: When one remote chunk fails, immediately fallback all pending chunks from that host
4. **Seamless retry**: Fallback blocks are added to fetch queue as if they were originally requested

**File**: `/core/src/main/scala/org/apache/spark/MapOutputTracker.scala` (lines 1756-1773)

```scala
def getMapStatusesForMergeStatus(
    shuffleId: Int,
    partitionId: Int,
    mapStatuses: Array[MapStatus],
    tracker: RoaringBitmap): Iterator[(BlockManagerId, collection.Seq[(BlockId, Long, Int)])] = {

  val splitsByAddress = new HashMap[BlockManagerId, ListBuffer[(BlockId, Long, Int)]]

  for ((status, mapIndex) <- mapStatuses.zipWithIndex) {
    // Only add blocks that are part of the failed chunk
    if (tracker.contains(mapIndex)) {
      MapOutputTracker.validateStatus(status, shuffleId, partitionId)
      splitsByAddress.getOrElseUpdate(status.location, ListBuffer()) +=
        ((ShuffleBlockId(shuffleId, status.mapId, partitionId),
          status.getSizeForBlock(partitionId), mapIndex))
    }
  }

  splitsByAddress.iterator
}
```

The bitmap precisely identifies which original blocks to fetch, avoiding fetching blocks that were never merged into the failed chunk.

#### 6.4 Epoch Tracking for Stale Status

**File**: `/core/src/main/scala/org/apache/spark/MapOutputTracker.scala`

**Driver-side epoch management** (lines 1192-1197):
```scala
def incrementEpoch(): Unit = {
  epochLock.synchronized {
    epoch += 1
    logDebug("Increasing epoch to " + epoch)
  }
}

def getEpoch: Long = {
  epochLock.synchronized {
    return epoch
  }
}
```

The epoch is incremented when:
- Map output is unregistered (`unregisterMapOutput`, line 874)
- Merge output is unregistered (`unregisterMergeResult`, line 924)
- Outputs removed on host/executor (`removeOutputsOnHost`, line 948, `removeOutputsOnExecutor`, line 958)

**Task-level epoch propagation**: When a task is launched, it carries `taskDescription.epoch = mapOutputTracker.getEpoch`. Upon task start, the executor checks:

```scala
// In TaskRunner
def run(): Unit = {
  // Update epoch
  val taskMemoryManager = new TaskMemoryManager(env.memoryManager, taskId)
  val deserializeStartTime = System.currentTimeMillis()
  val deserializeStartCpuTime = if (threadMXBean.isCurrentThreadCpuTimeSupported) {
    threadMXBean.getCurrentThreadCpuTime
  } else 0L

  // Update epoch before running task
  env.mapOutputTracker.asInstanceOf[MapOutputTrackerWorker].updateEpoch(task.epoch)
  // ... run task
}
```

**Worker-side epoch check** (MapOutputTracker.scala, lines 1529-1539):
```scala
def updateEpoch(newEpoch: Long): Unit = {
  epochLock.synchronized {
    if (newEpoch > epoch) {
      logInfo(log"Updating epoch to ${MDC(EPOCH, newEpoch)} and clearing cache")
      epoch = newEpoch
      mapStatuses.clear()
      mergeStatuses.clear()
      shufflePushMergerLocations.clear()
    }
  }
}
```

This ensures executors always work with up-to-date shuffle status after failures.

**Note**: While the codebase implements `epoch` tracking in `MapOutputTracker`, there are **no direct `shuffleFileLostEpoch` or `executorFailureEpoch` fields**. These concepts may be documented in design docs but are not explicitly implemented as separate fields in the current code. The single `epoch` counter serves to invalidate cached status on any shuffle-related failure.

### 7. Complete Data Flow Diagram

```mermaid
sequenceDiagram
    participant Driver
    participant MapTask
    participant ExternalShuffle as External Shuffle<br/>Service
    participant MapOutputTracker as MapOutputTracker<br/>(Driver)
    participant ReduceTask
    participant BlockManager

    Note over Driver: Stage Submission
    Driver->>MapTask: Launch map tasks
    Note over MapTask: Map Task Execution
    MapTask->>MapTask: Execute UDF, partition data
    MapTask->>MapTask: SortShuffleWriter.write()
    MapTask->>BlockManager: Write shuffle data/index/checksum files
    BlockManager-->>MapTask: Files written

    alt Push-based shuffle enabled
        MapTask->>MapTask: ShuffleBlockPusher.initiateBlockPush()
        loop For each block to push
            MapTask->>ExternalShuffle: Push shuffle block
            ExternalShuffle->>ExternalShuffle: Merge into partition file
            ExternalShuffle-->>MapTask: Push success/failure
        end
        MapTask->>Driver: Notify push completion
    end

    MapTask->>MapOutputTracker: Register MapStatus
    MapOutputTracker->>MapOutputTracker: Update ShuffleStatus

    alt All maps complete
        Driver->>ExternalShuffle: Finalize shuffle merge
        ExternalShuffle->>ExternalShuffle: Close files, write metadata
        ExternalShuffle-->>Driver: Return MergeStatuses
        Driver->>MapOutputTracker: Register MergeStatus
    end

    Note over Driver: Reduce Stage Submission
    Driver->>ReduceTask: Launch reduce tasks with epoch
    ReduceTask->>ReduceTask: Check and update epoch
    ReduceTask->>MapOutputTracker: Request shuffle status
    MapOutputTracker-->>ReduceTask: Return MapStatus + MergeStatus

    ReduceTask->>ReduceTask: Resolve block locations<br/>(prioritize merged)

    alt Fetch push-merged blocks
        ReduceTask->>ExternalShuffle: Request merged block metadata
        ExternalShuffle-->>ReduceTask: Return chunk bitmaps
        loop For each chunk
            ReduceTask->>ExternalShuffle: Fetch chunk
            alt Chunk fetch success
                ExternalShuffle-->>ReduceTask: Chunk data
                ReduceTask->>ReduceTask: Verify checksum, decompress
            else Chunk fetch failed/corrupted
                ReduceTask->>ReduceTask: Initiate fallback
                ReduceTask->>MapOutputTracker: Get original blocks for chunk
                MapOutputTracker-->>ReduceTask: Original block locations
                loop For blocks in bitmap
                    ReduceTask->>BlockManager: Fetch original block
                    BlockManager-->>ReduceTask: Block data
                end
            end
        end
    end

    alt Fetch unmerged blocks
        loop For each unmerged block
            ReduceTask->>BlockManager: Fetch shuffle block
            alt Block fetch success
                BlockManager-->>ReduceTask: Block data
                ReduceTask->>ReduceTask: Verify checksum
            else Block fetch failed
                ReduceTask->>ReduceTask: Throw FetchFailedException
                ReduceTask->>Driver: Report FetchFailed
                Driver->>MapOutputTracker: Unregister map/merge output
                Driver->>MapOutputTracker: Increment epoch
                Driver->>Driver: Mark stages as failed
                Driver->>Driver: Schedule ResubmitFailedStages
                Note over Driver: Recompute failed map stage
            end
        end
    end

    ReduceTask->>ReduceTask: Process records
    ReduceTask->>Driver: Task success
```

### 8. Failure Recovery Flow Diagram

```mermaid
flowchart TD
    Start([Reduce Task Fetches Block]) --> FetchAttempt[Attempt Block Fetch]
    FetchAttempt --> FetchResult{Fetch Result?}

    FetchResult -->|Success| CheckSize{Size > 0?}
    CheckSize -->|Yes| Decompress[Decompress/Decrypt]
    CheckSize -->|No| CheckBlockType1{Merged Block?}
    CheckBlockType1 -->|Yes| Fallback1[Initiate Fallback]
    CheckBlockType1 -->|No| ThrowFetch1[Throw FetchFailedException]

    Decompress --> CheckCorrupt{Decompression<br/>Success?}
    CheckCorrupt -->|Yes| CheckChecksum{Checksum<br/>Enabled?}
    CheckCorrupt -->|No| CheckRetry{First<br/>Corruption?}

    CheckChecksum -->|Yes| VerifyChecksum[Verify Checksum]
    CheckChecksum -->|No| Success([Return Block Data])
    VerifyChecksum --> ChecksumMatch{Match?}
    ChecksumMatch -->|Yes| Success
    ChecksumMatch -->|No| CheckRetry

    CheckRetry -->|Yes| MarkCorrupt[Mark Block as Corrupted]
    MarkCorrupt --> RetryFetch[Add to Retry Queue]
    RetryFetch --> FetchAttempt

    CheckRetry -->|No| CheckBlockType2{Merged Block?}
    CheckBlockType2 -->|Yes| Fallback2[Initiate Fallback]
    CheckBlockType2 -->|No| DiagnoseChecksum{Checksum<br/>Enabled?}

    DiagnoseChecksum -->|Yes| Diagnose[ShuffleChecksumHelper.diagnoseCorruption]
    DiagnoseChecksum -->|No| ThrowFetch2[Throw FetchFailedException]
    Diagnose --> CheckCause{Diagnosis<br/>Result?}

    CheckCause -->|DISK_ISSUE| ThrowDisk["Throw FetchFailedException<br/>(Disk Corruption)"]
    CheckCause -->|NETWORK_ISSUE| ThrowNetwork["Throw FetchFailedException<br/>(Network Corruption)"]
    CheckCause -->|Unknown| ThrowUnknown["Throw FetchFailedException<br/>(Unknown Cause)"]

    FetchResult -->|Failure| CheckOOM{Netty OOM?}
    CheckOOM -->|Yes & Below Max Retries| DeferRetry[Defer to Retry Queue]
    CheckOOM -->|No or Max Retries| CheckBlockType3{Merged Block?}
    CheckBlockType3 -->|Yes| Fallback3[Initiate Fallback]
    CheckBlockType3 -->|No| ThrowFetch3[Throw FetchFailedException]

    Fallback1 --> GetBitmap[Get Chunk Bitmap]
    Fallback2 --> GetBitmap
    Fallback3 --> GetBitmap
    GetBitmap --> QueryTracker[MapOutputTracker.getMapSizesForMergeResult]
    QueryTracker --> BatchFallback{Remote<br/>Chunks?}
    BatchFallback -->|Yes| FallbackAll[Fallback All Pending<br/>Chunks from Host]
    BatchFallback -->|No| FallbackSingle[Fallback Single Chunk]
    FallbackAll --> AddToQueue[Add Original Blocks to Fetch Queue]
    FallbackSingle --> AddToQueue
    AddToQueue --> ContinueFetch([Continue with Next Block])

    ThrowFetch1 --> HandleFetch[Task Catches FetchFailedException]
    ThrowFetch2 --> HandleFetch
    ThrowFetch3 --> HandleFetch
    ThrowDisk --> HandleFetch
    ThrowNetwork --> HandleFetch
    ThrowUnknown --> HandleFetch

    HandleFetch --> SetContext[TaskContext.setFetchFailed]
    SetContext --> ReportDriver[Report to Driver]
    ReportDriver --> DriverHandle[DAGScheduler.handleTaskCompletion]
    DriverHandle --> UnregisterOutput[Unregister Map/Merge Output]
    UnregisterOutput --> IncrementEpoch[Increment Epoch]
    IncrementEpoch --> MarkFailed[Mark Stages as Failed]
    MarkFailed --> Schedule[Schedule ResubmitFailedStages]
    Schedule --> Recompute[Recompute Map Stage]
    Recompute --> LaunchNew[Launch New Tasks with New Epoch]
    LaunchNew --> UpdateEpoch[Executors Update Epoch,<br/>Clear Cached Status]
    UpdateEpoch --> End([Stage Recomputation])

    DeferRetry --> ContinueFetch
```

### 9. Key File References

#### Core Shuffle Components
- **ShuffleDependency**: `/core/src/main/scala/org/apache/spark/Dependency.scala` (lines 84-254)
- **MapOutputTracker**: `/core/src/main/scala/org/apache/spark/MapOutputTracker.scala`
  - ShuffleStatus: lines 58-494
  - MapOutputTrackerMaster: lines 708-1275
  - MapOutputTrackerWorker: lines 1286-1540
- **MergeStatus**: `/core/src/main/scala/org/apache/spark/scheduler/MergeStatus.scala` (lines 45-116)

#### Shuffle Write Path
- **ShuffleWriter**: `/core/src/main/scala/org/apache/spark/shuffle/ShuffleWriter.scala` (lines 27-37)
- **SortShuffleWriter**: `/core/src/main/scala/org/apache/spark/shuffle/sort/SortShuffleWriter.scala` (lines 29-115)
- **UnsafeShuffleWriter**: `/core/src/main/java/org/apache/spark/shuffle/sort/UnsafeShuffleWriter.java`
- **IndexShuffleBlockResolver**: `/core/src/main/scala/org/apache/spark/shuffle/IndexShuffleBlockResolver.scala` (lines 57-300)

#### Push-Based Shuffle
- **ShuffleBlockPusher**: `/core/src/main/scala/org/apache/spark/shuffle/ShuffleBlockPusher.scala` (lines 52-400)
- **RemoteBlockPushResolver**: `/common/network-shuffle/src/main/java/org/apache/spark/network/shuffle/RemoteBlockPushResolver.java` (lines 97-300)
- **MergeStatuses** (protocol): `/common/network-shuffle/src/main/java/org/apache/spark/network/shuffle/protocol/MergeStatuses.java`

#### Shuffle Read Path
- **ShuffleBlockFetcherIterator**: `/core/src/main/scala/org/apache/spark/storage/ShuffleBlockFetcherIterator.scala`
  - Initialization: lines 710-744
  - Block fetching: lines 264-385
  - Result processing: lines 807-1000
- **PushBasedFetchHelper**: `/core/src/main/scala/org/apache/spark/storage/PushBasedFetchHelper.scala`
  - Metadata fetch: lines 157-198
  - Fallback logic: lines 315-359
- **BlockManager**: `/core/src/main/scala/org/apache/spark/storage/BlockManager.scala`

#### Checksum and Failure Handling
- **ShuffleChecksumHelper**: `/common/network-shuffle/src/main/java/org/apache/spark/network/shuffle/checksum/ShuffleChecksumHelper.java`
  - Checksum creation: lines 43-80
  - Corruption diagnosis: lines 126-176
- **FetchFailedException**: `/core/src/main/scala/org/apache/spark/shuffle/FetchFailedException.scala` (lines 35-73)
- **TaskEndReason**: `/core/src/main/scala/org/apache/spark/TaskEndReason.scala`
  - FetchFailed: lines 83-108
- **DAGScheduler**: `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala`
  - FetchFailed handling: lines 2213-2360
  - Task completion: lines 2028-2188

---

## Conclusion

Apache Spark's shuffle system represents a sophisticated implementation of distributed data exchange with multiple optimization layers. The push-based shuffle enhancement, introduced in Spark 3.2, significantly reduces the number of connections and improves performance for large-scale shuffles by proactively merging data at external shuffle services.

Key architectural insights:

1. **Two-tier status tracking**: The system maintains both `MapStatus` for original blocks and `MergeStatus` for merged partitions, enabling flexible fallback strategies.

2. **Chunk-level granularity**: Merged shuffle files are divided into chunks with associated bitmaps, allowing precise identification of affected original blocks when corruption occurs.

3. **Epoch-based invalidation**: A single epoch counter efficiently invalidates stale cached status across all executors, ensuring consistency after failures.

4. **Progressive fallback**: The system gracefully degrades from merged blocks to chunks to original blocks, maximizing the benefits of push-based shuffle while maintaining robustness.

5. **Checksum-based diagnosis**: Three-way checksum comparison (reader, writer, recalculated) enables root cause analysis of data corruption, distinguishing disk vs. network issues.

6. **Throttled fetching**: Sophisticated flow control prevents resource exhaustion through configurable limits on bytes in flight, concurrent requests, and per-host connections.

This comprehensive design ensures that Spark can efficiently handle large-scale shuffles while gracefully recovering from various failure scenarios, making it suitable for production data processing at massive scales.
