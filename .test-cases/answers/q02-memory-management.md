# Apache Spark Unified Memory Management: Memory Pressure Propagation in Shuffle Spill Scenarios

## Executive Summary

Apache Spark's unified memory management system implements a sophisticated mechanism for handling memory pressure when multiple concurrent tasks compete for execution memory during shuffle operations. This document analyzes the complete propagation mechanism from initial memory requests through spill decisions, storage eviction, unmanaged memory tracking, and memory release.

### Key Architectural Components

The system consists of four primary layers:

1. **UnifiedMemoryManager**: Top-level coordinator implementing the soft boundary between execution and storage pools
2. **ExecutionMemoryPool/StorageMemoryPool**: Per-mode (on-heap/off-heap) memory pools with atomic tracking
3. **TaskMemoryManager**: Per-task coordination of memory consumers and spill decisions
4. **MemoryConsumers**: Individual data structures (ShuffleExternalSorter, ExternalAppendOnlyMap) that can spill

### The 1/2N Fair Memory Guarantee

The system implements a fair memory allocation scheme where N is the number of active tasks. Each task is guaranteed to acquire at least 1/(2N) of the total execution memory pool before being forced to spill. This is enforced through a blocking wait mechanism in ExecutionMemoryPool.acquireMemory() (lines 92-149 in ExecutionMemoryPool.scala).

The guarantee works as follows:
- Each task can grow up to 1/N of the total memory (its "fair share")
- However, tasks are blocked from spilling until they reach at least 1/(2N)
- When a new task joins, existing tasks may need to wait and yield memory
- This prevents thrashing where tasks repeatedly spill due to unfair allocation

### Memory Pressure Propagation Flow

When a memory consumer needs memory:

1. **Request Phase**: Consumer calls TaskMemoryManager.acquireExecutionMemory()
2. **Pool Acquisition**: TaskMemoryManager delegates to MemoryManager.acquireExecutionMemory()
3. **Fair Arbitration**: ExecutionMemoryPool checks if granting memory would violate fairness
4. **Storage Borrowing**: If needed, UnifiedMemoryManager.maybeGrowExecutionPool() evicts storage blocks
5. **Spill Cascade**: If still insufficient, TaskMemoryManager triggers spills on other consumers
6. **Allocation**: Memory is granted up to available amount

### Storage Eviction Mechanism

When execution needs memory and storage has borrowed it:

1. StorageMemoryPool.freeSpaceToShrinkPool() calculates evictable space
2. MemoryStore.evictBlocksToFreeSpace() selects blocks using LinkedHashMap (LRU order)
3. Blocks from different RDDs than the requester are preferred (prevents cyclic eviction)
4. BlockInfoManager write locks prevent evicting actively-read blocks
5. Evicted blocks are written to disk via BlockEvictionHandler
6. Memory is atomically transferred from storage to execution pool

### Unmanaged Memory Tracking

Components like RocksDB that manage memory outside Spark register as UnmanagedMemoryConsumers:

1. Periodic polling (configurable interval) queries each consumer's memory usage
2. Usage is aggregated by MemoryMode (ON_HEAP/OFF_HEAP) in AtomicLong counters
3. During allocation decisions, unmanaged memory reduces the "effective" available memory
4. This prevents over-allocation that could lead to OOM errors
5. Inactive consumers (returning -1L) are automatically unregistered

### Synchronization and Deadlock Prevention

The system uses a hierarchical locking strategy:

- **MemoryManager lock**: Top-level synchronization for all memory operations
- **ExecutionMemoryPool lock**: Same as MemoryManager (passed as constructor parameter)
- **TaskMemoryManager synchronized blocks**: Protects consumer list and spill coordination
- **MemoryStore.entries lock**: Separate lock for block metadata access

Deadlock is prevented through:
- Single global lock at MemoryManager level (no lock ordering issues)
- Spill operations never call acquireMemory() (documented in MemoryConsumer.spill())
- Non-blocking tryLock for block eviction candidates
- Clear separation between memory accounting and actual data operations

## Detailed Answer

### 1. UnifiedMemoryManager and Fair Memory Allocation (1/2N Guarantee)

The UnifiedMemoryManager implements the core memory allocation policy through its acquireExecutionMemory method located at `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/memory/UnifiedMemoryManager.scala` (lines 134-204).

#### Memory Pool Architecture

Spark divides available memory into execution and storage regions with a soft boundary:

```
Total Memory = (Heap - 300MB) * spark.memory.fraction (default 0.6)
Storage Region = Total Memory * spark.memory.storageFraction (default 0.5)
Execution Region = Total Memory - Storage Region
```

The key insight is that these are not hard partitions. Storage can borrow from execution when free, and execution can evict storage blocks to reclaim borrowed memory.

#### The acquireExecutionMemory Implementation

When a task requests execution memory, the flow begins at UnifiedMemoryManager.acquireExecutionMemory():

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/memory/UnifiedMemoryManager.scala`

```scala
// Lines 134-204
override private[memory] def acquireExecutionMemory(
    numBytes: Long,
    taskAttemptId: Long,
    memoryMode: MemoryMode): Long = synchronized {

  // Select appropriate pools based on memory mode
  val (executionPool, storagePool, storageRegionSize, maxMemory) = memoryMode match {
    case MemoryMode.ON_HEAP => (
      onHeapExecutionMemoryPool,
      onHeapStorageMemoryPool,
      onHeapStorageRegionSize,
      maxHeapMemory)
    case MemoryMode.OFF_HEAP => (...)
  }

  // Nested function to grow execution by shrinking storage
  def maybeGrowExecutionPool(extraMemoryNeeded: Long): Unit = {
    if (extraMemoryNeeded > 0) {
      val memoryReclaimableFromStorage = math.max(
        storagePool.memoryFree,
        storagePool.poolSize - storageRegionSize)
      if (memoryReclaimableFromStorage > 0) {
        val spaceToReclaim = storagePool.freeSpaceToShrinkPool(
          math.min(extraMemoryNeeded, memoryReclaimableFromStorage))
        storagePool.decrementPoolSize(spaceToReclaim)
        executionPool.incrementPoolSize(spaceToReclaim)
      }
    }
  }

  // Calculate max pool size considering unmanaged memory
  def computeMaxExecutionPoolSize(): Long = {
    val unmanagedMemory = getUnmanagedMemoryUsed(memoryMode)
    val availableMemory = maxMemory - math.min(storagePool.memoryUsed, storageRegionSize)
    math.max(0L, availableMemory - unmanagedMemory)
  }

  executionPool.acquireMemory(
    numBytes, taskAttemptId, maybeGrowExecutionPool, () => computeMaxExecutionPoolSize())
}
```

The key innovations here are:

1. **Dynamic Pool Growth**: The `maybeGrowExecutionPool` callback allows the execution pool to expand by evicting storage blocks
2. **Unmanaged Memory Accounting**: The `computeMaxExecutionPoolSize` function reduces available memory by unmanaged usage
3. **Synchronized Access**: All operations are synchronized on the MemoryManager instance

#### Fair Allocation in ExecutionMemoryPool

The actual 1/2N guarantee is implemented in ExecutionMemoryPool.acquireMemory():

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/memory/ExecutionMemoryPool.scala`

```scala
// Lines 92-149
private[memory] def acquireMemory(
    numBytes: Long,
    taskAttemptId: Long,
    maybeGrowPool: Long => Unit = (additionalSpaceNeeded: Long) => (),
    computeMaxPoolSize: () => Long = () => poolSize): Long = lock.synchronized {

  // Register this task if not already tracked
  if (!memoryForTask.contains(taskAttemptId)) {
    memoryForTask(taskAttemptId) = 0L
    lock.notifyAll()  // Wake waiting tasks to recalculate N
  }

  while (true) {
    val numActiveTasks = memoryForTask.keys.size
    val curMem = memoryForTask(taskAttemptId)

    // Try to grow pool by evicting storage
    maybeGrowPool(numBytes - memoryFree)

    // Calculate fair share bounds
    val maxPoolSize = computeMaxPoolSize()
    val maxMemoryPerTask = maxPoolSize / numActiveTasks      // 1/N
    val minMemoryPerTask = poolSize / (2 * numActiveTasks)   // 1/2N

    // Grant as much as possible within fair share
    val maxToGrant = math.min(numBytes, math.max(0, maxMemoryPerTask - curMem))
    val toGrant = math.min(maxToGrant, memoryFree)

    // Block if we haven't reached our 1/2N guarantee
    if (toGrant < numBytes && curMem + toGrant < minMemoryPerTask) {
      logInfo(s"TID $taskAttemptId waiting for at least 1/2N of $poolName pool to be free")
      lock.wait()
    } else {
      memoryForTask(taskAttemptId) += toGrant
      return toGrant
    }
  }
}
```

**Critical Behaviors**:

1. **Blocking Wait**: If a task has less than 1/(2N) and can't get more, it waits rather than spilling
2. **Dynamic N**: When tasks join/leave, N changes, triggering notifyAll() to wake waiting tasks
3. **Bounded Growth**: Tasks can't exceed 1/N even if memory is available
4. **Incremental Grants**: Tasks may receive less than requested, triggering iterative allocation

This design prevents starvation while avoiding the opposite problem of allowing one task to consume all memory before others can ramp up.

### 2. TaskMemoryManager Coordination with Spill-Capable Consumers

The TaskMemoryManager serves as the per-task coordinator between the MemoryManager and individual memory consumers (data structures).

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/java/org/apache/spark/memory/TaskMemoryManager.java`

#### Consumer Registration and Memory Acquisition

When a consumer (like ShuffleExternalSorter or ExternalAppendOnlyMap) needs memory:

```java
// Lines 159-238
public long acquireExecutionMemory(long required, MemoryConsumer requestingConsumer) {
  synchronized (this) {
    // First attempt: try to get memory from MemoryManager
    long got = memoryManager.acquireExecutionMemory(required, taskAttemptId, mode);

    // If insufficient, trigger spills on other consumers
    if (got < required) {
      // Build priority queue sorted by memory usage
      TreeMap<Long, List<MemoryConsumer>> sortedConsumers = new TreeMap<>();
      for (MemoryConsumer c: consumers) {
        if (c.getUsed() > 0 && c.getMode() == mode) {
          long key = c == requestingConsumer ? 0 : c.getUsed();
          sortedConsumers.computeIfAbsent(key, k -> new ArrayList<>(1)).add(c);
        }
      }

      // Iteratively spill consumers starting with those closest to needed amount
      while (got < required && !sortedConsumers.isEmpty()) {
        Map.Entry<Long, List<MemoryConsumer>> currentEntry =
          sortedConsumers.ceilingEntry(required - got);
        // If no consumer has enough alone, spill the largest
        if (currentEntry == null) {
          currentEntry = sortedConsumers.lastEntry();
        }
        List<MemoryConsumer> cList = currentEntry.getValue();
        got += trySpillAndAcquire(requestingConsumer, required - got, cList, cList.size() - 1);
        if (cList.isEmpty()) {
          sortedConsumers.remove(currentEntry.getKey());
        }
      }
    }

    consumers.add(requestingConsumer);

    // Track peak memory by mode
    if (mode == MemoryMode.OFF_HEAP) {
      synchronized (offHeapMemoryLock) {
        currentOffHeapMemory += got;
        peakOffHeapMemory = Math.max(peakOffHeapMemory, currentOffHeapMemory);
      }
    } else {
      synchronized (onHeapMemoryLock) {
        currentOnHeapMemory += got;
        peakOnHeapMemory = Math.max(peakOnHeapMemory, currentOnHeapMemory);
      }
    }

    return got;
  }
}
```

**Spill Selection Strategy**:

The algorithm prioritizes spilling consumers that:
1. Have at least as much memory as needed (minimize number of spills)
2. If none qualify, spill the largest consumer (free the most memory)
3. Never spill the requesting consumer itself (except as last resort, priority 0)

```java
// Lines 249-296
private long trySpillAndAcquire(
    MemoryConsumer requestingConsumer,
    long requested,
    List<MemoryConsumer> cList,
    int idx) {
  MemoryConsumer consumerToSpill = cList.get(idx);
  try {
    long released = consumerToSpill.spill(requested, requestingConsumer);
    if (released > 0) {
      // CRITICAL: Other tasks may grab freed memory before we can (SPARK-35486)
      // Must re-acquire rather than assume we get it all
      return memoryManager.acquireExecutionMemory(requested, taskAttemptId, mode);
    } else {
      cList.remove(idx);  // Consumer had nothing to spill
      return 0;
    }
  } catch (IOException e) {
    // Spill failures are fatal to avoid data loss
    throw new SparkOutOfMemoryError("SPILL_OUT_OF_MEMORY", ...);
  }
}
```

**Important Race Condition Handling (SPARK-35486)**:

When a consumer spills and releases memory, the ExecutionMemoryPool immediately notifies ALL waiting tasks via `lock.notifyAll()`. This means another task might acquire the freed memory before the spilling task can reclaim it. The solution is to always re-acquire after spilling rather than assuming the memory is available.

### 3. ShuffleExternalSorter and ExternalAppendOnlyMap Spill Triggers

Both data structures implement the MemoryConsumer interface and handle spilling differently based on their use cases.

#### ShuffleExternalSorter (Tungsten-based, used in sort-based shuffle)

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/java/org/apache/spark/shuffle/sort/ShuffleExternalSorter.java`

ShuffleExternalSorter uses off-heap memory with explicit page allocation:

```java
// Lines 423-460 - Record insertion with spill checks
public void insertRecord(Object recordBase, long recordOffset, int length, int partitionId)
    throws IOException {

  // Trigger 1: Element count threshold
  if (inMemSorter.numRecords() >= numElementsForSpillThreshold) {
    logger.info("Spilling data because number of spilledRecords ({}) crossed threshold {}",
      inMemSorter.numRecords(), numElementsForSpillThreshold);
    spill();
  }

  // Trigger 2: Size threshold
  final long usedMemory = getMemoryUsage();
  if (usedMemory >= sizeInBytesForSpillThreshold) {
    logger.info("Spilling data because memory usage ({}) crossed threshold {}",
      usedMemory, sizeInBytesForSpillThreshold);
    spill();
  }

  // Trigger 3: Pointer array growth failure
  growPointerArrayIfNecessary();  // May trigger spill internally

  // Trigger 4: Page allocation failure
  acquireNewPageIfNecessary(required);  // May trigger spill via OOM

  // ... copy record data ...
}
```

The spill operation:

```java
// Lines 300-314
@Override
public long spill(long size, MemoryConsumer trigger) throws IOException {
  if (trigger != this || inMemSorter == null || inMemSorter.numRecords() == 0) {
    return 0L;
  }

  writeSortedFile(false);  // Write sorted data to disk
  final long spillSize = freeMemory();  // Release all pages
  inMemSorter.reset();
  taskContext.taskMetrics().incMemoryBytesSpilled(spillSize);
  return spillSize;
}

private long freeMemory() {
  long memoryFreed = 0;
  for (MemoryBlock block : allocatedPages) {
    memoryFreed += block.size();
    freePage(block);  // Returns memory to TaskMemoryManager
  }
  allocatedPages.clear();
  currentPage = null;
  return memoryFreed;
}
```

**Key Points**:
- All-or-nothing spilling: entire in-memory dataset is written
- Pointer array and data pages freed separately
- Multiple spill files accumulate and are merged at the end
- Metrics track spill size separately from shuffle write size

#### ExternalAppendOnlyMap (Scala-based, used in aggregations)

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/util/collection/ExternalAppendOnlyMap.scala`

ExternalAppendOnlyMap uses the Spillable trait for adaptive memory management:

```scala
// Lines 144-168
def insertAll(entries: Iterator[Product2[K, V]]): Unit = {
  while (entries.hasNext) {
    curEntry = entries.next()
    val estimatedSize = currentMap.estimateSize()
    if (estimatedSize > _peakMemoryUsedBytes) {
      _peakMemoryUsedBytes = estimatedSize
    }

    // Check if we should spill
    if (maybeSpill(currentMap, estimatedSize)) {
      currentMap = new SizeTrackingAppendOnlyMap[K, C]
    }
    currentMap.changeValue(curEntry._1, update)
    addElementsRead()
  }
}
```

The Spillable.maybeSpill() method implements adaptive thresholds:

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/util/collection/Spillable.scala`

```scala
// Lines 86-112
protected def maybeSpill(collection: C, currentMemory: Long): Boolean = {
  val shouldSpill = if (_elementsRead > numElementsForceSpillThreshold
      || currentMemory > maxSizeForceSpillThreshold) {
    // Hard limits exceeded
    true
  } else if (_elementsRead % 32 == 0 && currentMemory >= myMemoryThreshold) {
    // Check every 32 elements if we've hit our soft threshold
    val amountToRequest = 2 * currentMemory - myMemoryThreshold
    val granted = acquireMemory(amountToRequest)  // Try to grow
    myMemoryThreshold += granted
    // Spill if we couldn't grow enough
    currentMemory >= myMemoryThreshold
  } else {
    false
  }

  if (shouldSpill) {
    _spillCount += 1
    spill(collection)
    _elementsRead = 0
    _memoryBytesSpilled += currentMemory
    releaseMemory()
  }
  shouldSpill
}
```

**Adaptive Threshold Growth**:
- Starts with initial threshold (default 5MB)
- Every 32 elements, checks if current size exceeds threshold
- Requests 2x current size, grows threshold by amount granted
- If grant is insufficient, triggers spill
- This minimizes small spills while preventing runaway growth

The actual spill to disk:

```scala
// Lines 186-190, 215-259
override protected[this] def spill(collection: SizeTracker): Unit = {
  val inMemoryIterator = currentMap.destructiveSortedIterator(keyComparator)
  val diskMapIterator = spillMemoryIteratorToDisk(inMemoryIterator)
  spilledMaps += diskMapIterator
}

private def spillMemoryIteratorToDisk(inMemoryIterator: Iterator[(K, C)]): DiskMapIterator = {
  val (blockId, file) = diskBlockManager.createTempLocalBlock()
  val writer = blockManager.getDiskWriter(blockId, file, ser, fileBufferSize, writeMetrics)

  // Write in batches to reduce serializer overhead
  while (inMemoryIterator.hasNext) {
    val kv = inMemoryIterator.next()
    writer.write(kv._1, kv._2)
    objectsWritten += 1

    if (objectsWritten == serializerBatchSize) {
      val segment = writer.commitAndGet()
      batchSizes += segment.length
      _diskBytesSpilled += segment.length
      objectsWritten = 0
    }
  }

  new DiskMapIterator(file, blockId, batchSizes)
}
```

**Differences from ShuffleExternalSorter**:
- Uses on-heap memory with SizeEstimator tracking
- Adaptive thresholds that grow with data
- Spill files can be iteratively read back for merging
- Final iterator merges in-memory and spilled data using priority queue

### 4. Storage Memory Eviction to Make Room for Execution

When execution needs more memory than is currently free, it can evict cached blocks from storage. This flow begins in UnifiedMemoryManager.maybeGrowExecutionPool().

#### StorageMemoryPool Shrinking

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/memory/StorageMemoryPool.scala`

```scala
// Lines 126-139
def freeSpaceToShrinkPool(spaceToFree: Long): Long = lock.synchronized {
  // First reclaim free memory
  val spaceFreedByReleasingUnusedMemory = math.min(spaceToFree, memoryFree)
  val remainingSpaceToFree = spaceToFree - spaceFreedByReleasingUnusedMemory

  if (remainingSpaceToFree > 0) {
    // If free memory wasn't enough, evict blocks
    val spaceFreedByEviction =
      memoryStore.evictBlocksToFreeSpace(None, remainingSpaceToFree, memoryMode)
    spaceFreedByReleasingUnusedMemory + spaceFreedByEviction
  } else {
    spaceFreedByReleasingUnusedMemory
  }
}
```

#### MemoryStore Block Eviction

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/storage/memory/MemoryStore.scala`

```scala
// Lines 472-545
private[spark] def evictBlocksToFreeSpace(
    blockId: Option[BlockId],
    space: Long,
    memoryMode: MemoryMode): Long = {

  memoryManager.synchronized {
    var freedMemory = 0L
    val rddToAdd = blockId.flatMap(getRddId)
    val selectedBlocks = new ArrayBuffer[BlockId]

    // Select blocks to evict
    entries.synchronized {
      val iterator = entries.entrySet().iterator()
      while (freedMemory < space && iterator.hasNext) {
        val pair = iterator.next()
        val blockId = pair.getKey
        val entry = pair.getValue

        // Evictable if: same memory mode and different RDD
        if (entry.memoryMode == memoryMode &&
            (rddToAdd.isEmpty || rddToAdd != getRddId(blockId))) {

          // Try non-blocking write lock (skip if block is being read)
          if (blockInfoManager.lockForWriting(blockId, blocking = false).isDefined) {
            selectedBlocks += blockId
            freedMemory += entry.size
          }
        }
      }
    }

    // Drop selected blocks
    if (freedMemory >= space) {
      selectedBlocks.foreach { blockId =>
        val entry = entries.synchronized { entries.get(blockId) }
        if (entry != null) {
          dropBlock(blockId, entry)
          afterDropAction(blockId)
        }
      }
      freedMemory
    } else {
      // Not enough memory available, unlock and return 0
      selectedBlocks.foreach(blockInfoManager.unlock)
      0L
    }
  }
}
```

**Critical Eviction Policies**:

1. **LRU Order**: Uses LinkedHashMap with access-order=true, so iterator gives least-recently-used blocks first
2. **RDD Isolation**: Avoids evicting blocks from the same RDD to prevent cyclic replacement patterns
3. **Non-blocking Locks**: Uses tryLock to skip blocks that are currently being read
4. **Atomic Selection**: Selects all blocks before evicting any to ensure sufficient space
5. **Mode Matching**: Only evicts blocks in the same memory mode (on-heap/off-heap) as requested

The actual block drop is handled by BlockEvictionHandler:

```scala
def dropBlock[T](blockId: BlockId, entry: MemoryEntry[T]): Unit = {
  val data = entry match {
    case DeserializedMemoryEntry(values, _, _, _) => Left(values)
    case SerializedMemoryEntry(buffer, _, _) => Right(buffer)
  }
  val newEffectiveStorageLevel =
    blockEvictionHandler.dropFromMemory(blockId, () => data)(entry.classTag)

  if (newEffectiveStorageLevel.isValid) {
    // Block still exists in another store (e.g., disk)
    blockInfoManager.unlock(blockId)
  } else {
    // Block fully removed
    blockInfoManager.removeBlock(blockId)
  }
}
```

### 5. Unmanaged Memory Tracking and Integration

Unmanaged memory refers to memory consumed outside Spark's direct management, such as RocksDB state stores or native libraries. This must be tracked to prevent over-allocation.

#### Registration and Polling Infrastructure

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/memory/UnifiedMemoryManager.scala`

```scala
// Lines 266-311 - Registration infrastructure
private val unmanagedMemoryConsumers =
  new ConcurrentHashMap[UnmanagedMemoryConsumerId, UnmanagedMemoryConsumer]

private val unmanagedOnHeapUsed = new AtomicLong(0L)
private val unmanagedOffHeapUsed = new AtomicLong(0L)

def registerUnmanagedMemoryConsumer(
    unmanagedMemoryConsumer: UnmanagedMemoryConsumer): Unit = {
  val id = unmanagedMemoryConsumer.unmanagedMemoryConsumerId
  unmanagedMemoryConsumers.put(id, unmanagedMemoryConsumer)
}
```

Polling is started automatically when UnifiedMemoryManager is created:

```scala
// Lines 86-91
if (unmanagedMemoryPollingIntervalMs > 0) {
  UnifiedMemoryManager.startPollingIfNeeded(unmanagedMemoryPollingIntervalMs)
}

// Lines 352-372 - Singleton polling thread
private[memory] def startPollingIfNeeded(pollingIntervalMs: Long): Unit = {
  if (pollingStarted.compareAndSet(false, true)) {
    unmanagedMemoryPoller = ThreadUtils.newDaemonSingleThreadScheduledExecutor(
      "unmanaged-memory-poller")

    val pollingTask = new Runnable {
      override def run(): Unit = Utils.tryLogNonFatalError {
        pollUnmanagedMemoryUsers()
      }
    }

    unmanagedMemoryPoller.scheduleAtFixedRate(
      pollingTask, 0L, pollingIntervalMs, TimeUnit.MILLISECONDS)
  }
}
```

**Key Design Decisions**:
- Single JVM-wide polling thread (not per-executor)
- Uses AtomicBoolean to ensure only one poller is created
- Daemon thread so it won't prevent JVM shutdown
- Wraps polling in tryLogNonFatalError to continue on failures

The polling logic:

```scala
// Lines 374-425
private def pollUnmanagedMemoryUsers(): Unit = {
  val consumers = unmanagedMemoryConsumers.asScala.toMap

  // Query each consumer's memory usage
  val memoryUsages = consumers.map { case (userId, memoryUser) =>
    try {
      val memoryUsed = memoryUser.getMemBytesUsed
      if (memoryUsed == -1L) {
        // Mark for removal (consumer is inactive)
        (userId, memoryUser, None)
      } else if (memoryUsed < 0L) {
        logWarning(s"Invalid memory usage value $memoryUsed from $userId")
        (userId, memoryUser, Some(0L))
      } else {
        (userId, memoryUser, Some(memoryUsed))
      }
    } catch {
      case NonFatal(e) =>
        logWarning(s"Failed to get memory usage for $userId", e)
        (userId, memoryUser, Some(0L))  // Treat as 0 on error
    }
  }

  // Remove inactive consumers
  memoryUsages.filter(_._3.isEmpty).foreach { case (userId, _, _) =>
    unmanagedMemoryConsumers.remove(userId)
    logInfo(s"Removed inactive unmanaged memory consumer $userId")
  }

  // Aggregate by memory mode
  val activeUsages = memoryUsages.filter(_._3.isDefined)
  val onHeapTotal = activeUsages
    .filter(_._2.memoryMode == MemoryMode.ON_HEAP)
    .map(_._3.get)
    .sum
  val offHeapTotal = activeUsages
    .filter(_._2.memoryMode == MemoryMode.OFF_HEAP)
    .map(_._3.get)
    .sum

  // Update cached values atomically
  unmanagedOnHeapUsed.set(onHeapTotal)
  unmanagedOffHeapUsed.set(offHeapTotal)
}
```

#### Integration with Memory Allocation

Unmanaged memory usage affects allocation decisions in two places:

**1. Execution Memory Allocation** (UnifiedMemoryManager.scala, lines 195-200):

```scala
def computeMaxExecutionPoolSize(): Long = {
  val unmanagedMemory = getUnmanagedMemoryUsed(memoryMode)
  val availableMemory = maxMemory - math.min(storagePool.memoryUsed, storageRegionSize)
  // Reduce available memory by unmanaged usage
  math.max(0L, availableMemory - unmanagedMemory)
}
```

This function is passed as a callback to ExecutionMemoryPool.acquireMemory() and is called on each iteration of the acquisition loop. This ensures the 1/N fair share calculation accounts for unmanaged memory:

```scala
val maxPoolSize = computeMaxPoolSize()  // Includes unmanaged adjustment
val maxMemoryPerTask = maxPoolSize / numActiveTasks
```

**2. Storage Memory Allocation** (UnifiedMemoryManager.scala, lines 223-238):

```scala
override def acquireStorageMemory(
    blockId: BlockId,
    numBytes: Long,
    memoryMode: MemoryMode): Boolean = synchronized {

  val unmanagedMemory = getUnmanagedMemoryUsed(memoryMode)
  val effectiveMaxMemory = math.max(0L, maxMemory - unmanagedMemory)

  if (numBytes > effectiveMaxMemory) {
    logInfo(s"Will not store $blockId as required space ($numBytes bytes) " +
      s"exceeds memory limit ($effectiveMaxMemory bytes)" +
      (if (unmanagedMemory > 0) s" (unmanaged memory: $unmanagedMemory bytes)" else ""))
    return false
  }

  // ... rest of storage allocation ...
}
```

**Benefits of Unmanaged Memory Tracking**:
- Prevents OOM by reserving headroom for unmanaged components
- Provides visibility into total memory usage for monitoring
- Enables better capacity planning for structured streaming with state stores
- Allows graceful degradation rather than sudden failures

### 6. Memory Release Propagation

Memory release occurs in three scenarios: task completion, explicit release after spill, and partial release during execution.

#### Task Completion Release

When a task finishes, TaskMemoryManager.cleanUpAllAllocatedMemory() is called:

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/java/org/apache/spark/memory/TaskMemoryManager.java`

```java
// Lines 528-556
public long cleanUpAllAllocatedMemory() {
  synchronized (this) {
    // Log any leaked memory from consumers
    for (MemoryConsumer c: consumers) {
      if (c != null && c.getUsed() > 0) {
        logger.debug("unreleased {} memory from {}",
          Utils.bytesToString(c.getUsed()), c);
      }
    }
    consumers.clear();

    // Free all pages
    for (MemoryBlock page : pageTable) {
      if (page != null) {
        page.pageNumber = MemoryBlock.FREED_IN_TMM_PAGE_NUMBER;
        memoryManager.tungstenMemoryAllocator().free(page);
      }
    }
    Arrays.fill(pageTable, null);
  }

  // Release unused acquired memory
  memoryManager.releaseExecutionMemory(
    acquiredButNotUsed, taskAttemptId, tungstenMemoryMode);

  // Release all tracked execution memory for this task
  return memoryManager.releaseAllExecutionMemoryForTask(taskAttemptId);
}
```

This calls into MemoryManager:

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/memory/MemoryManager.scala`

```scala
// Lines 142-145
private[memory] def releaseAllExecutionMemoryForTask(taskAttemptId: Long): Long = synchronized {
  onHeapExecutionMemoryPool.releaseAllMemoryForTask(taskAttemptId) +
    offHeapExecutionMemoryPool.releaseAllMemoryForTask(taskAttemptId)
}
```

Which delegates to ExecutionMemoryPool:

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/memory/ExecutionMemoryPool.scala`

```scala
// Lines 154-172
def releaseMemory(numBytes: Long, taskAttemptId: Long): Unit = lock.synchronized {
  val curMem = memoryForTask.getOrElse(taskAttemptId, 0L)
  val memoryToFree = if (curMem < numBytes) {
    logWarning(s"Release called on $numBytes bytes but task only has $curMem")
    curMem
  } else {
    numBytes
  }

  if (memoryForTask.contains(taskAttemptId)) {
    memoryForTask(taskAttemptId) -= memoryToFree
    if (memoryForTask(taskAttemptId) <= 0) {
      memoryForTask.remove(taskAttemptId)  // Task no longer active
    }
  }

  lock.notifyAll()  // Wake all waiting tasks
}
```

**Critical Notification**: The `lock.notifyAll()` call wakes all tasks blocked in acquireMemory(). This is necessary because:
1. The number of active tasks N has decreased
2. Each waiting task needs to recalculate its 1/(2N) minimum
3. There's now more memory available for others to acquire

#### Post-Spill Release

After a memory consumer spills, it releases its memory:

**ShuffleExternalSorter**:
```java
public long spill(long size, MemoryConsumer trigger) throws IOException {
  writeSortedFile(false);
  final long spillSize = freeMemory();  // Frees all pages
  return spillSize;
}

private long freeMemory() {
  for (MemoryBlock block : allocatedPages) {
    freePage(block);  // Calls taskMemoryManager.freePage()
  }
}
```

**ExternalAppendOnlyMap** (via Spillable):
```scala
protected def maybeSpill(collection: C, currentMemory: Long): Boolean = {
  if (shouldSpill) {
    spill(collection)
    releaseMemory()  // Returns memory to pool
  }
}

def releaseMemory(): Unit = {
  freeMemory(myMemoryThreshold - initialMemoryThreshold)
  myMemoryThreshold = initialMemoryThreshold
}
```

The release flows through:
1. MemoryConsumer.freeMemory() or freePage()
2. TaskMemoryManager.releaseExecutionMemory()
3. MemoryManager.releaseExecutionMemory()
4. ExecutionMemoryPool.releaseMemory()
5. lock.notifyAll() to wake waiters

### 7. Synchronization Mechanisms and Deadlock Prevention

The memory management system uses a carefully designed locking hierarchy to ensure correctness while avoiding deadlocks.

#### Primary Locks

**1. MemoryManager Global Lock**

All memory allocation and release operations synchronize on the MemoryManager instance:

```scala
// UnifiedMemoryManager.scala, line 137
override private[memory] def acquireExecutionMemory(...): Long = synchronized {
  // All execution memory operations
}

// Line 209
override def acquireStorageMemory(...): Boolean = synchronized {
  // All storage memory operations
}
```

**2. ExecutionMemoryPool Lock**

ExecutionMemoryPool uses the same lock as MemoryManager (passed in constructor):

```scala
// ExecutionMemoryPool.scala, line 43-46
class ExecutionMemoryPool(
    lock: Object,  // This is the MemoryManager instance
    memoryMode: MemoryMode
  ) extends MemoryPool(lock)
```

**3. TaskMemoryManager Synchronization**

TaskMemoryManager uses `synchronized(this)` for consumer coordination:

```java
// TaskMemoryManager.java, line 167
public long acquireExecutionMemory(long required, MemoryConsumer requestingConsumer) {
  synchronized (this) {
    // Consumer list and spill coordination
  }
}
```

**4. MemoryStore.entries Lock**

MemoryStore uses a separate lock for block metadata:

```scala
// MemoryStore.scala, line 93
private val entries = new LinkedHashMap[BlockId, MemoryEntry[_]](32, 0.75f, true)

// Line 157
entries.synchronized {
  entries.put(blockId, entry)
}
```

#### Deadlock Prevention Strategies

**1. Single Global Lock for Memory Accounting**

By using the MemoryManager instance as the global lock for all memory operations, lock ordering issues are eliminated. All memory allocation paths acquire this one lock.

**2. No Allocation in Spill**

The most critical rule for deadlock prevention:

```java
// MemoryConsumer.java, lines 74-77
/**
 * Note: In order to avoid possible deadlock, should not call acquireMemory() from spill().
 */
public abstract long spill(long size, MemoryConsumer trigger) throws IOException;
```

If spill() called acquireMemory(), we could get:
- Task A holds memory lock, calls Task B's spill()
- Task B's spill() tries to acquire memory lock
- Deadlock!

**3. Non-blocking Locks for Eviction**

When selecting blocks to evict, MemoryStore uses non-blocking locks:

```scala
// MemoryStore.scala, line 497
if (blockInfoManager.lockForWriting(blockId, blocking = false).isDefined) {
  selectedBlocks += blockId
}
```

This prevents deadlock between memory operations and block I/O operations.

**4. Separate Lock for Block Metadata**

The `entries.synchronized` lock is separate from `memoryManager.synchronized`:

```scala
// MemoryStore.scala, lines 487-503
entries.synchronized {
  val iterator = entries.entrySet().iterator()
  while (freedMemory < space && iterator.hasNext) {
    // Select blocks without holding memory lock
  }
}

// Then later, with memory lock:
memoryManager.synchronized {
  selectedBlocks.foreach { blockId =>
    dropBlock(blockId, entry)
  }
}
```

This allows block selection and memory accounting to proceed independently.

#### Wait/Notify Protocol

The system uses wait() and notifyAll() for fair allocation:

```scala
// ExecutionMemoryPool.scala
while (true) {
  // ... calculate fair shares ...

  if (toGrant < numBytes && curMem + toGrant < minMemoryPerTask) {
    lock.wait()  // Block until memory becomes available
  } else {
    memoryForTask(taskAttemptId) += toGrant
    return toGrant
  }
}
```

NotifyAll is called in several places:
- When a new task joins (changes N)
- When any task releases memory
- When a task completes

**Why notifyAll() instead of notify()**:

With notify(), only one waiting task would wake up. But when N changes or memory is released, ALL tasks need to recalculate their fair shares. Using notifyAll() ensures all waiters re-evaluate their conditions.

#### Potential Race Conditions and Mitigations

**SPARK-35486: Memory Stolen After Spill**

```java
// TaskMemoryManager.java, lines 269-274
long released = consumerToSpill.spill(requested, requestingConsumer);
if (released > 0) {
  // CRITICAL: Other tasks may acquire freed memory before we can
  // Must re-acquire rather than assume we get it
  return memoryManager.acquireExecutionMemory(requested, taskAttemptId, mode);
}
```

The fix is to always re-acquire after spilling, accepting that we might get less than was released.

**SPARK-12155: Incorrect Fair Share Calculation**

The original implementation didn't account for storage memory that could be evicted:

```scala
// Old (incorrect):
val maxMemoryPerTask = executionPool.poolSize / numActiveTasks

// New (correct):
val maxMemoryPerTask = computeMaxExecutionPoolSize() / numActiveTasks
// where computeMaxExecutionPoolSize includes potentially evictable storage
```

Without this, tasks might spill prematurely even though storage memory could be evicted.

## Code References

### Core Memory Management Components

1. **UnifiedMemoryManager**
   - File: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/memory/UnifiedMemoryManager.scala`
   - Key methods:
     - acquireExecutionMemory() (lines 134-204): Main entry point for execution memory
     - maybeGrowExecutionPool() (lines 160-177): Storage eviction trigger
     - computeMaxExecutionPoolSize() (lines 195-200): Unmanaged memory integration
     - acquireStorageMemory() (lines 206-248): Storage memory acquisition

2. **MemoryManager (Base Class)**
   - File: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/memory/MemoryManager.scala`
   - Key methods:
     - releaseExecutionMemory() (lines 127-135): Memory release
     - releaseAllExecutionMemoryForTask() (lines 142-145): Task cleanup
     - setMemoryStore() (lines 85-88): Storage integration

3. **ExecutionMemoryPool**
   - File: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/memory/ExecutionMemoryPool.scala`
   - Key methods:
     - acquireMemory() (lines 92-149): Fair allocation with 1/2N guarantee
     - releaseMemory() (lines 154-172): Release with notification
     - releaseAllMemoryForTask() (lines 178-182): Task completion

4. **StorageMemoryPool**
   - File: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/memory/StorageMemoryPool.scala`
   - Key methods:
     - acquireMemory() (lines 73-104): Storage allocation with eviction
     - freeSpaceToShrinkPool() (lines 126-139): Pool shrinking for execution

5. **TaskMemoryManager**
   - File: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/java/org/apache/spark/memory/TaskMemoryManager.java`
   - Key methods:
     - acquireExecutionMemory() (lines 159-238): Consumer coordination
     - trySpillAndAcquire() (lines 249-296): Spill selection and execution
     - cleanUpAllAllocatedMemory() (lines 528-556): Task cleanup
     - allocatePage() (lines 371-424): Tungsten page allocation

### Memory Consumers

6. **MemoryConsumer (Base Class)**
   - File: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/java/org/apache/spark/memory/MemoryConsumer.java`
   - Key methods:
     - spill() (line 84): Abstract spill interface
     - acquireMemory() (lines 137-141): Memory acquisition
     - freeMemory() (lines 146-149): Memory release
     - allocatePage()/freePage() (lines 117-132): Page management

7. **ShuffleExternalSorter**
   - File: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/java/org/apache/spark/shuffle/sort/ShuffleExternalSorter.java`
   - Key methods:
     - insertRecord() (lines 423-460): Record insertion with spill checks
     - spill() (lines 300-314): Spill trigger
     - writeSortedFile() (lines 168-295): Spill execution
     - freeMemory() (lines 335-347): Page release

8. **Spillable (Base Class)**
   - File: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/util/collection/Spillable.scala`
   - Key methods:
     - maybeSpill() (lines 86-112): Adaptive spill decision
     - spill() (line 118-132): Force spill handling
     - releaseMemory() (lines 142-145): Memory release

9. **ExternalAppendOnlyMap**
   - File: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/util/collection/ExternalAppendOnlyMap.scala`
   - Key methods:
     - insertAll() (lines 144-168): Insert with spill checks
     - spill() (lines 186-190): Spill trigger
     - spillMemoryIteratorToDisk() (lines 215-259): Spill execution
     - forceSpill() (lines 196-210): Force spill handling

### Storage System

10. **MemoryStore**
    - File: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/storage/memory/MemoryStore.scala`
    - Key methods:
      - evictBlocksToFreeSpace() (lines 472-560): Block eviction
      - putIterator() (lines 190-297): Unroll-based block insertion
      - remove() (lines 428-441): Block removal

### Unmanaged Memory

11. **UnmanagedMemoryConsumer (Interface)**
    - File: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/memory/UnmanagedMemoryConsumer.scala`
    - Key methods:
      - getMemBytesUsed() (line 71): Memory usage query

12. **UnifiedMemoryManager (Unmanaged Support)**
    - File: `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/memory/UnifiedMemoryManager.scala`
    - Key methods:
      - registerUnmanagedMemoryConsumer() (lines 293-297): Consumer registration
      - startPollingIfNeeded() (lines 352-372): Polling initialization
      - pollUnmanagedMemoryUsers() (lines 374-425): Periodic polling
      - getUnmanagedMemoryUsed() (lines 98-107): Usage query

## Architectural Diagrams

### Memory Pressure Propagation Flow

```mermaid
sequenceDiagram
    participant Consumer as MemoryConsumer<br/>(ShuffleExternalSorter/<br/>ExternalAppendOnlyMap)
    participant TMM as TaskMemoryManager
    participant UMM as UnifiedMemoryManager
    participant ExecPool as ExecutionMemoryPool
    participant StoragePool as StorageMemoryPool
    participant MemStore as MemoryStore

    Consumer->>TMM: acquireExecutionMemory(size)
    TMM->>UMM: acquireExecutionMemory(size, taskId, mode)
    UMM->>ExecPool: acquireMemory(size, taskId, callbacks)

    alt Sufficient free memory in execution pool
        ExecPool-->>UMM: Grant memory
        UMM-->>TMM: Return granted size
        TMM-->>Consumer: Memory granted
    else Need to grow execution pool (storage borrowed)
        ExecPool->>UMM: maybeGrowExecutionPool(deficit)
        UMM->>StoragePool: freeSpaceToShrinkPool(amount)
        StoragePool->>MemStore: evictBlocksToFreeSpace(amount)
        MemStore->>MemStore: Select LRU blocks (different RDD)
        MemStore->>MemStore: Lock blocks for writing (non-blocking)
        MemStore->>MemStore: dropFromMemory (write to disk)
        MemStore-->>StoragePool: Return freed bytes
        StoragePool->>StoragePool: decrementPoolSize(freed)
        StoragePool-->>UMM: Space freed
        UMM->>ExecPool: incrementPoolSize(freed)
        ExecPool->>ExecPool: Recompute maxMemoryPerTask
        ExecPool-->>UMM: Grant memory
        UMM-->>TMM: Return granted size
        TMM-->>Consumer: Memory granted (may be partial)
    else Still insufficient after storage eviction
        ExecPool->>ExecPool: Check 1/2N guarantee
        alt Task has < 1/2N
            ExecPool->>ExecPool: lock.wait()
            Note over ExecPool: Block until another task<br/>releases memory
        else Task has >= 1/2N
            ExecPool-->>UMM: Grant partial/zero
            UMM-->>TMM: Return granted size
            TMM->>TMM: Build sortedConsumers by memory usage
            TMM->>TMM: Select victim consumer (smallest >= needed)
            TMM->>Consumer: spill(size, trigger)
            Consumer->>Consumer: Write data to disk
            Consumer->>Consumer: Free all pages/memory
            Consumer-->>TMM: Return spilled bytes
            TMM->>UMM: acquireExecutionMemory(size, taskId, mode)
            Note over TMM,UMM: Re-acquire after spill<br/>(SPARK-35486)
            UMM-->>TMM: Return granted size
            TMM-->>Consumer: Memory granted (may still be partial)
        end
    end
```

### Memory Pool Architecture

```mermaid
graph TB
    subgraph "JVM Heap"
        Reserved[Reserved System<br/>300MB]
        Managed[Managed Memory<br/>spark.memory.fraction * usable]
    end

    subgraph "Unified Managed Memory"
        Managed --> ExecRegion[Execution Region<br/>dynamic size]
        Managed --> StorageRegion[Storage Region<br/>dynamic size]

        ExecRegion --> OnHeapExec[On-Heap<br/>Execution Pool]
        ExecRegion --> OffHeapExec[Off-Heap<br/>Execution Pool]

        StorageRegion --> OnHeapStorage[On-Heap<br/>Storage Pool]
        StorageRegion --> OffHeapStorage[Off-Heap<br/>Storage Pool]
    end

    subgraph "Memory Consumers"
        OnHeapExec --> Spillable[Spillable Collections<br/>ExternalAppendOnlyMap<br/>ExternalSorter]
        OffHeapExec --> Tungsten[Tungsten Operators<br/>ShuffleExternalSorter<br/>SortMergeJoin]

        OnHeapStorage --> CachedRDD[Cached RDD Blocks<br/>Deserialized Objects]
        OffHeapStorage --> SerializedCache[Cached RDD Blocks<br/>Serialized Bytes]
    end

    subgraph "Unmanaged Memory"
        Unmanaged[Unmanaged Components]
        Unmanaged --> RocksDB[RocksDB<br/>State Stores]
        Unmanaged --> Native[Native Libraries<br/>Custom Allocators]
    end

    Unmanaged -.Polled.-> OnHeapExec
    Unmanaged -.Polled.-> OffHeapExec

    style Managed fill:#e1f5ff
    style ExecRegion fill:#ffe1e1
    style StorageRegion fill:#e1ffe1
    style Unmanaged fill:#fff3e1
```

### Fair Memory Allocation (1/2N Guarantee)

```mermaid
graph TD
    Start[Task requests N bytes] --> CheckTask{Task registered<br/>in pool?}
    CheckTask -->|No| Register[Register task<br/>memoryForTask += 0<br/>lock.notifyAll]
    CheckTask -->|Yes| Continue[Continue]
    Register --> Continue

    Continue --> CalcN[numActiveTasks = memoryForTask.size<br/>curMem = memoryForTask[taskId]]

    CalcN --> TryGrow[maybeGrowExecutionPool<br/>numBytes - memoryFree]

    TryGrow --> CalcMax[maxPoolSize = computeMaxPoolSize<br/>accounts for unmanaged memory]

    CalcMax --> CalcShares[maxMemoryPerTask = maxPoolSize / N<br/>minMemoryPerTask = poolSize / 2N]

    CalcShares --> CalcGrant[maxToGrant = min numBytes, max 0, maxMemoryPerTask - curMem<br/>toGrant = min maxToGrant, memoryFree]

    CalcGrant --> CheckEnough{toGrant >= numBytes<br/>OR<br/>curMem + toGrant >= minMemoryPerTask?}

    CheckEnough -->|Yes| Grant[memoryForTask[taskId] += toGrant<br/>return toGrant]

    CheckEnough -->|No| Wait[lock.wait]
    Wait --> WakeUp[Woken by notifyAll]
    WakeUp --> CalcN

    Grant --> End[Memory granted]

    style Wait fill:#ffe1e1
    style Grant fill:#e1ffe1
    style CalcShares fill:#e1f5ff
```

### Task Memory Release and Notification

```mermaid
sequenceDiagram
    participant Task as Task Completion/<br/>Spill Event
    participant TMM as TaskMemoryManager
    participant MM as MemoryManager
    participant Pool as ExecutionMemoryPool
    participant WaitingTasks as Waiting Tasks

    alt Task Completion
        Task->>TMM: cleanUpAllAllocatedMemory()
        TMM->>TMM: Free all pages
        TMM->>TMM: Clear consumers
        TMM->>MM: releaseAllExecutionMemoryForTask(taskId)
        MM->>Pool: releaseAllMemoryForTask(taskId)
        Pool->>Pool: freedBytes = memoryForTask[taskId]
        Pool->>Pool: memoryForTask.remove(taskId)
        Pool->>WaitingTasks: lock.notifyAll()
        Note over WaitingTasks: N decreased!<br/>All tasks recalculate<br/>1/2N and 1/N
    else After Spill
        Task->>TMM: Consumer.freeMemory(spilledBytes)
        TMM->>MM: releaseExecutionMemory(spilledBytes, taskId)
        MM->>Pool: releaseMemory(spilledBytes, taskId)
        Pool->>Pool: memoryForTask[taskId] -= spilledBytes
        Pool->>WaitingTasks: lock.notifyAll()
        Note over WaitingTasks: More memory available!<br/>Tasks re-check conditions
    else Partial Release
        Task->>TMM: Consumer.freeMemory(partialBytes)
        TMM->>MM: releaseExecutionMemory(partialBytes, taskId)
        MM->>Pool: releaseMemory(partialBytes, taskId)
        Pool->>Pool: memoryForTask[taskId] -= partialBytes
        Pool->>WaitingTasks: lock.notifyAll()
    end

    WaitingTasks->>WaitingTasks: Wake from lock.wait()
    WaitingTasks->>Pool: Re-enter acquisition loop
    WaitingTasks->>WaitingTasks: Recalculate N, 1/N, 1/2N
    WaitingTasks->>WaitingTasks: Check if condition met
```

### Unmanaged Memory Tracking System

```mermaid
graph LR
    subgraph "External Components"
        RocksDB[RocksDB State Store]
        Native[Native Library]
        Other[Other Unmanaged<br/>Components]
    end

    subgraph "Registration"
        RocksDB --> Register1[registerUnmanagedMemoryConsumer]
        Native --> Register2[registerUnmanagedMemoryConsumer]
        Other --> Register3[registerUnmanagedMemoryConsumer]

        Register1 --> Registry[ConcurrentHashMap<br/>unmanagedMemoryConsumers]
        Register2 --> Registry
        Register3 --> Registry
    end

    subgraph "Polling Thread"
        Scheduler[ScheduledExecutorService<br/>singleton per JVM] -->|Every N ms| Poll[pollUnmanagedMemoryUsers]

        Poll --> Query[Query each consumer:<br/>getMemBytesUsed]

        Query --> Handle{Return value?}

        Handle -->|>= 0| Aggregate[Aggregate by<br/>MemoryMode]
        Handle -->|-1| Remove[Remove from registry<br/>consumer inactive]
        Handle -->|Exception| LogWarn[Log warning<br/>treat as 0]

        Aggregate --> Update[AtomicLong.set<br/>unmanagedOnHeapUsed<br/>unmanagedOffHeapUsed]
    end

    subgraph "Memory Allocation Integration"
        Update --> OnHeapCheck[On-Heap Allocation Check]
        Update --> OffHeapCheck[Off-Heap Allocation Check]

        OnHeapCheck --> ExecCalc[computeMaxExecutionPoolSize<br/>availableMemory - unmanagedOnHeapUsed]
        OnHeapCheck --> StorageCalc[acquireStorageMemory<br/>maxMemory - unmanagedOnHeapUsed]

        OffHeapCheck --> ExecCalcOff[computeMaxExecutionPoolSize<br/>availableMemory - unmanagedOffHeapUsed]
        OffHeapCheck --> StorageCalcOff[acquireStorageMemory<br/>maxMemory - unmanagedOffHeapUsed]
    end

    style Registry fill:#e1f5ff
    style Update fill:#ffe1e1
    style ExecCalc fill:#e1ffe1
    style StorageCalc fill:#e1ffe1
```

### Synchronization and Deadlock Prevention

```mermaid
graph TB
    subgraph "Lock Hierarchy"
        L1[MemoryManager<br/>Global Lock]
        L2A[ExecutionMemoryPool<br/>uses same lock]
        L2B[StorageMemoryPool<br/>uses same lock]
        L3[TaskMemoryManager<br/>synchronized this]
        L4[MemoryStore.entries<br/>separate lock]
        L5[BlockInfoManager<br/>separate per-block locks]

        L1 -.same lock.-> L2A
        L1 -.same lock.-> L2B
    end

    subgraph "Deadlock Prevention Rules"
        Rule1[Rule 1: Single global lock<br/>for all memory accounting]
        Rule2[Rule 2: Never call acquireMemory<br/>from within spill]
        Rule3[Rule 3: Use non-blocking locks<br/>for block eviction]
        Rule4[Rule 4: Separate metadata locks<br/>from memory accounting]
    end

    subgraph "Wait/Notify Protocol"
        Wait1[Task waits if:<br/>toGrant &lt; needed AND<br/>curMem + toGrant &lt; 1/2N]

        Notify1[NotifyAll on:<br/>- New task joins<br/>- Any task releases memory<br/>- Task completes]

        Wait1 --> Notify1
        Notify1 --> Recalc[All waiters recalculate:<br/>- N = numActiveTasks<br/>- maxPerTask = maxPool / N<br/>- minPerTask = poolSize / 2N]
    end

    subgraph "Race Condition Handling"
        SPARK35486[SPARK-35486:<br/>Memory stolen after spill]
        Fix1[Always re-acquire<br/>after triggering spill]

        SPARK12155[SPARK-12155:<br/>Wrong fair share calculation]
        Fix2[Include evictable storage<br/>in maxPoolSize]

        SPARK35486 --> Fix1
        SPARK12155 --> Fix2
    end

    style Rule2 fill:#ffe1e1
    style Fix1 fill:#e1ffe1
    style Fix2 fill:#e1ffe1
```

## Conclusion

Apache Spark's unified memory management system represents a sophisticated approach to resource allocation in a multi-tenant execution environment. The key insights are:

1. **Soft Boundaries**: The unified model allows dynamic borrowing between execution and storage, maximizing utilization while maintaining isolation through eviction policies.

2. **Fair Allocation**: The 1/2N guarantee ensures that tasks don't thrash due to unfair memory distribution, while the 1/N cap prevents any single task from monopolizing resources.

3. **Adaptive Spilling**: Different consumers use different strategies (element count, size thresholds, adaptive growth) based on their data structures and use cases.

4. **Unmanaged Integration**: By tracking external memory usage through periodic polling, Spark can make allocation decisions that account for the full memory footprint, preventing OOMs from unmanaged components.

5. **Synchronization Simplicity**: Using a single global lock for memory accounting eliminates lock ordering issues, while careful separation of concerns (memory vs. I/O) prevents deadlocks.

6. **Race Condition Awareness**: The system explicitly handles known races (SPARK-35486, SPARK-12155) through careful re-acquisition and accounting strategies.

The result is a memory management system that scales from single-task workloads to highly concurrent shuffle-heavy applications, gracefully degrading to disk when memory pressure exceeds available resources while maintaining fairness and preventing starvation.
