# Memory Pressure Propagation in Spark's Unified Memory Management System

## Executive Summary

Well now, honey child, let me tell you about how Spark's unified memory management keeps the peace when multiple tasks are all trying to grab memory at the same time during shuffle operations. This is some beautiful engineering, if I do say so myself!

Spark's **UnifiedMemoryManager** implements a sophisticated memory arbitration system that dynamically shares a memory pool between **execution** (shuffles, joins, sorts, aggregations) and **storage** (caching). The system enforces a **1/2N guarantee** ensuring each of N active tasks can acquire at least 1/(2N) of the execution memory pool before being forced to spill, preventing memory starvation.

### Key Components and Flow

1. **UnifiedMemoryManager** (`UnifiedMemoryManager.scala`) - The top-level coordinator that manages the soft boundary between execution and storage pools, allowing memory borrowing in both directions.

2. **ExecutionMemoryPool** (`ExecutionMemoryPool.scala`) - Implements fair memory allocation using the 1/2N guarantee through a wait/notify mechanism that blocks tasks until they can acquire their minimum share.

3. **TaskMemoryManager** (`TaskMemoryManager.java`) - Per-task memory manager that coordinates between memory consumers (sorters, maps) and the global ExecutionMemoryPool, orchestrating spills when memory is insufficient.

4. **Memory Consumers** - Components like `ShuffleExternalSorter`, `ExternalAppendOnlyMap`, and `Spillable` that implement the `spill()` interface to release memory under pressure.

### Memory Pressure Propagation Sequence

When memory pressure occurs during a shuffle:

1. A task's `MemoryConsumer` (e.g., `ShuffleExternalSorter`) requests memory via `TaskMemoryManager.acquireExecutionMemory()`
2. The request flows to `UnifiedMemoryManager.acquireExecutionMemory()` which may evict storage blocks
3. `ExecutionMemoryPool.acquireMemory()` enforces the 1/2N guarantee, potentially blocking if insufficient memory
4. If still insufficient, `TaskMemoryManager` iterates through registered consumers, calling `spill()` on each
5. Spilled memory is released back through the pool, triggering `notifyAll()` to wake waiting tasks

### Unmanaged Memory Integration

The system tracks memory consumed by external components like RocksDB through the `UnmanagedMemoryConsumer` interface, which is polled periodically (configured via `spark.memory.unmanagedMemoryPollingInterval`). This unmanaged memory is factored into allocation decisions to prevent over-allocation.

### Synchronization Design

All memory operations synchronize on the `MemoryManager` instance (line references: `ExecutionMemoryPool.scala:92-149`, `StorageMemoryPool.scala:73-104`). The design uses `wait()`/`notifyAll()` for task coordination, with careful ordering to prevent deadlocks. The critical rule: **never call `acquireMemory()` from within `spill()`** to avoid circular waiting.

---

## Detailed Answer

### 1. UnifiedMemoryManager's acquireExecutionMemory and the 1/2N Guarantee

The 1/2N guarantee is Spark's fair memory allocation policy implemented across two classes:

#### UnifiedMemoryManager.acquireExecutionMemory (lines 134-204)

```scala
// File: core/src/main/scala/org/apache/spark/memory/UnifiedMemoryManager.scala
override private[memory] def acquireExecutionMemory(
    numBytes: Long,
    taskAttemptId: Long,
    memoryMode: MemoryMode): Long = synchronized {
  // ... setup code ...

  def maybeGrowExecutionPool(extraMemoryNeeded: Long): Unit = {
    if (extraMemoryNeeded > 0) {
      // Reclaim memory from storage if storage has grown beyond its region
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

  def computeMaxExecutionPoolSize(): Long = {
    val unmanagedMemory = getUnmanagedMemoryUsed(memoryMode)
    val availableMemory = maxMemory - math.min(storagePool.memoryUsed, storageRegionSize)
    math.max(0L, availableMemory - unmanagedMemory)
  }

  executionPool.acquireMemory(
    numBytes, taskAttemptId, maybeGrowExecutionPool, () => computeMaxExecutionPoolSize())
}
```

#### ExecutionMemoryPool.acquireMemory - The 1/2N Implementation (lines 92-149)

```scala
// File: core/src/main/scala/org/apache/spark/memory/ExecutionMemoryPool.scala
private[memory] def acquireMemory(
    numBytes: Long,
    taskAttemptId: Long,
    maybeGrowPool: Long => Unit = (additionalSpaceNeeded: Long) => (),
    computeMaxPoolSize: () => Long = () => poolSize): Long = lock.synchronized {

  // Register task to track active count
  if (!memoryForTask.contains(taskAttemptId)) {
    memoryForTask(taskAttemptId) = 0L
    lock.notifyAll()  // Wake other tasks to recalculate N
  }

  while (true) {
    val numActiveTasks = memoryForTask.keys.size
    val curMem = memoryForTask(taskAttemptId)

    // Try to reclaim from storage first
    maybeGrowPool(numBytes - memoryFree)

    val maxPoolSize = computeMaxPoolSize()
    val maxMemoryPerTask = maxPoolSize / numActiveTasks    // 1/N
    val minMemoryPerTask = poolSize / (2 * numActiveTasks) // 1/2N

    // Cap allocation to keep within 1/N
    val maxToGrant = math.min(numBytes, math.max(0, maxMemoryPerTask - curMem))
    val toGrant = math.min(maxToGrant, memoryFree)

    // Block if we can't reach 1/2N minimum
    if (toGrant < numBytes && curMem + toGrant < minMemoryPerTask) {
      logInfo(s"TID $taskAttemptId waiting for at least 1/2N of pool to be free")
      lock.wait()  // Block until memory is freed
    } else {
      memoryForTask(taskAttemptId) += toGrant
      return toGrant
    }
  }
  0L
}
```

**Key Guarantees:**
- Each task gets **at least 1/(2N)** before blocking
- Each task is **capped at 1/N** to ensure fairness
- Tasks **block** (via `wait()`) when they cannot reach their minimum share
- Memory release **wakes** all waiting tasks via `notifyAll()`

### 2. TaskMemoryManager Coordination with Sorters

The `TaskMemoryManager` serves as the bridge between memory consumers and the global pool:

#### TaskMemoryManager.acquireExecutionMemory (lines 159-238)

```java
// File: core/src/main/java/org/apache/spark/memory/TaskMemoryManager.java
public long acquireExecutionMemory(long required, MemoryConsumer requestingConsumer) {
  MemoryMode mode = requestingConsumer.getMode();
  synchronized (this) {
    long got = memoryManager.acquireExecutionMemory(required, taskAttemptId, mode);

    // If we didn't get enough, try spilling other consumers
    if (got < required) {
      // Build priority map - consumers sorted by memory usage
      TreeMap<Long, List<MemoryConsumer>> sortedConsumers = new TreeMap<>();
      for (MemoryConsumer c: consumers) {
        if (c.getUsed() > 0 && c.getMode() == mode) {
          long key = c == requestingConsumer ? 0 : c.getUsed();
          List<MemoryConsumer> list = sortedConsumers.computeIfAbsent(key, k -> new ArrayList<>());
          list.add(c);
        }
      }

      // Spill consumers until we have enough memory
      while (got < required && !sortedConsumers.isEmpty()) {
        Map.Entry<Long, List<MemoryConsumer>> currentEntry =
          sortedConsumers.ceilingEntry(required - got);
        if (currentEntry == null) {
          currentEntry = sortedConsumers.lastEntry();  // Spill biggest if none sufficient
        }
        List<MemoryConsumer> cList = currentEntry.getValue();
        got += trySpillAndAcquire(requestingConsumer, required - got, cList, cList.size() - 1);
      }
    }
    consumers.add(requestingConsumer);
    return got;
  }
}
```

**Spill Strategy:**
1. First try the **smallest consumer with enough memory** to satisfy the request
2. Fall back to **largest consumer** if none sufficient
3. Continue spilling until request satisfied or no more consumers

#### ShuffleExternalSorter.spill (lines 300-314)

```java
// File: core/src/main/java/org/apache/spark/shuffle/sort/ShuffleExternalSorter.java
@Override
public long spill(long size, MemoryConsumer trigger) throws IOException {
  if (trigger != this || inMemSorter == null || inMemSorter.numRecords() == 0) {
    return 0L;  // Only spill if triggered by self and has data
  }

  writeSortedFile(false);  // Write current data to disk
  final long spillSize = freeMemory();  // Free memory pages
  inMemSorter.reset();
  taskContext.taskMetrics().incMemoryBytesSpilled(spillSize);
  return spillSize;
}
```

#### ExternalAppendOnlyMap.spill and forceSpill (lines 186-210)

```scala
// File: core/src/main/scala/org/apache/spark/util/collection/ExternalAppendOnlyMap.scala
override protected[this] def spill(collection: SizeTracker): Unit = {
  val inMemoryIterator = currentMap.destructiveSortedIterator(keyComparator)
  val diskMapIterator = spillMemoryIteratorToDisk(inMemoryIterator)
  spilledMaps += diskMapIterator
}

override protected[this] def forceSpill(): Boolean = {
  if (readingIterator != null) {
    val isSpilled = readingIterator.spill()
    if (isSpilled) currentMap = null
    isSpilled
  } else if (currentMap.size > 0) {
    spill(currentMap)
    currentMap = new SizeTrackingAppendOnlyMap[K, C]
    true
  } else {
    false
  }
}
```

### 3. Storage Memory Eviction Sequence

When execution needs memory that storage has borrowed:

```mermaid
sequenceDiagram
    participant Task as Task
    participant UMM as UnifiedMemoryManager
    participant EPool as ExecutionMemoryPool
    participant SPool as StorageMemoryPool
    participant MS as MemoryStore

    Task->>UMM: acquireExecutionMemory(numBytes)
    UMM->>UMM: synchronized { }
    UMM->>EPool: Check memoryFree

    alt Not enough free execution memory
        UMM->>UMM: maybeGrowExecutionPool(extraNeeded)
        UMM->>SPool: Calculate reclaimable memory
        Note over UMM,SPool: max(storagePool.memoryFree, poolSize - storageRegionSize)

        alt Storage has reclaimable memory
            UMM->>SPool: freeSpaceToShrinkPool(spaceToReclaim)
            SPool->>MS: evictBlocksToFreeSpace(space, memoryMode)
            MS->>MS: Select evictable blocks (LRU order)
            MS->>MS: Acquire write locks on selected blocks
            MS->>MS: dropFromMemory() for each block
            MS->>SPool: releaseMemory() for each dropped block
            SPool-->>UMM: Return freed space
            UMM->>SPool: decrementPoolSize(freed)
            UMM->>EPool: incrementPoolSize(freed)
        end
    end

    UMM->>EPool: acquireMemory(numBytes, taskId)
    EPool-->>UMM: Return granted amount
    UMM-->>Task: Return granted amount
```

#### StorageMemoryPool.freeSpaceToShrinkPool (lines 126-139)

```scala
// File: core/src/main/scala/org/apache/spark/memory/StorageMemoryPool.scala
def freeSpaceToShrinkPool(spaceToFree: Long): Long = lock.synchronized {
  val spaceFreedByReleasingUnusedMemory = math.min(spaceToFree, memoryFree)
  val remainingSpaceToFree = spaceToFree - spaceFreedByReleasingUnusedMemory
  if (remainingSpaceToFree > 0) {
    // Must evict blocks to free requested space
    val spaceFreedByEviction =
      memoryStore.evictBlocksToFreeSpace(None, remainingSpaceToFree, memoryMode)
    spaceFreedByReleasingUnusedMemory + spaceFreedByEviction
  } else {
    spaceFreedByReleasingUnusedMemory
  }
}
```

#### MemoryStore.evictBlocksToFreeSpace (lines 472-567)

The eviction uses **LRU ordering** (LinkedHashMap with access-order) and only evicts blocks that:
- Match the requested memory mode (on-heap or off-heap)
- Are not from the same RDD as the block being stored (avoids cyclic replacement)
- Can be write-locked (not currently being read)

### 4. Unmanaged Memory Tracking (RocksDB Example)

```mermaid
classDiagram
    class UnmanagedMemoryConsumer {
        <<interface>>
        +unmanagedMemoryConsumerId: UnmanagedMemoryConsumerId
        +memoryMode: MemoryMode
        +getMemBytesUsed(): Long
    }

    class UnmanagedMemoryConsumerId {
        +componentType: String
        +instanceKey: String
    }

    class UnifiedMemoryManager {
        -unmanagedOnHeapUsed: AtomicLong
        -unmanagedOffHeapUsed: AtomicLong
        -unmanagedMemoryConsumers: ConcurrentHashMap
        +registerUnmanagedMemoryConsumer()
        +unregisterUnmanagedMemoryConsumer()
        -pollUnmanagedMemoryUsers()
        -getUnmanagedMemoryUsed(mode): Long
    }

    UnmanagedMemoryConsumer --> UnmanagedMemoryConsumerId
    UnifiedMemoryManager ..> UnmanagedMemoryConsumer : polls
```

#### UnifiedMemoryManager Unmanaged Memory Integration (lines 69-107, 266-425)

```scala
// File: core/src/main/scala/org/apache/spark/memory/UnifiedMemoryManager.scala

// Configuration for polling interval
private val unmanagedMemoryPollingIntervalMs = conf.get(UNMANAGED_MEMORY_POLLING_INTERVAL)

// Tracking infrastructure
private val unmanagedMemoryConsumers = new ConcurrentHashMap[UnmanagedMemoryConsumerId, UnmanagedMemoryConsumer]
private val unmanagedOnHeapUsed = new AtomicLong(0L)
private val unmanagedOffHeapUsed = new AtomicLong(0L)

// Factor unmanaged memory into allocation decisions
private def getUnmanagedMemoryUsed(memoryMode: MemoryMode): Long = {
  if (unmanagedMemoryPollingIntervalMs <= 0) return 0L
  memoryMode match {
    case MemoryMode.ON_HEAP => UnifiedMemoryManager.unmanagedOnHeapUsed.get()
    case MemoryMode.OFF_HEAP => UnifiedMemoryManager.unmanagedOffHeapUsed.get()
  }
}

// In computeMaxExecutionPoolSize():
def computeMaxExecutionPoolSize(): Long = {
  val unmanagedMemory = getUnmanagedMemoryUsed(memoryMode)
  val availableMemory = maxMemory - math.min(storagePool.memoryUsed, storageRegionSize)
  math.max(0L, availableMemory - unmanagedMemory)  // Subtract unmanaged usage
}
```

#### Polling Mechanism (lines 374-425)

```scala
private def pollUnmanagedMemoryUsers(): Unit = {
  val consumers = unmanagedMemoryConsumers.asScala.toMap

  val memoryUsages = consumers.map { case (userId, memoryUser) =>
    try {
      val memoryUsed = memoryUser.getMemBytesUsed
      if (memoryUsed == -1L) {
        (userId, memoryUser, None)  // Mark for removal
      } else {
        (userId, memoryUser, Some(memoryUsed))
      }
    } catch {
      case NonFatal(e) =>
        (userId, memoryUser, Some(0L))  // Treat as 0 on error
    }
  }

  // Remove inactive consumers
  memoryUsages.filter(_._3.isEmpty).foreach { case (userId, _, _) =>
    unmanagedMemoryConsumers.remove(userId)
  }

  // Update cached totals atomically
  val onHeapTotal = activeUsages.filter(_._2.memoryMode == MemoryMode.ON_HEAP).map(_._3.get).sum
  val offHeapTotal = activeUsages.filter(_._2.memoryMode == MemoryMode.OFF_HEAP).map(_._3.get).sum
  unmanagedOnHeapUsed.set(onHeapTotal)
  unmanagedOffHeapUsed.set(offHeapTotal)
}
```

### 5. Memory Release Propagation

```mermaid
sequenceDiagram
    participant Consumer as MemoryConsumer
    participant TMM as TaskMemoryManager
    participant UMM as UnifiedMemoryManager
    participant EPool as ExecutionMemoryPool
    participant WaitingTask as Waiting Task

    Note over Consumer: Spill completes or task ends

    Consumer->>TMM: releaseExecutionMemory(size)
    TMM->>UMM: releaseExecutionMemory(size, taskId, mode)
    UMM->>UMM: synchronized { }
    UMM->>EPool: releaseMemory(size, taskId)

    EPool->>EPool: memoryForTask(taskId) -= size

    alt Task memory drops to 0
        EPool->>EPool: memoryForTask.remove(taskId)
    end

    EPool->>EPool: lock.notifyAll()

    Note over WaitingTask: Was blocked in wait()
    WaitingTask->>WaitingTask: Wakes up
    WaitingTask->>WaitingTask: Recalculates 1/2N with new N
    WaitingTask->>WaitingTask: Retries memory acquisition
```

#### ExecutionMemoryPool.releaseMemory (lines 154-172)

```scala
// File: core/src/main/scala/org/apache/spark/memory/ExecutionMemoryPool.scala
def releaseMemory(numBytes: Long, taskAttemptId: Long): Unit = lock.synchronized {
  val curMem = memoryForTask.getOrElse(taskAttemptId, 0L)
  val memoryToFree = if (curMem < numBytes) {
    logWarning(s"release called on $numBytes bytes but task only has $curMem")
    curMem
  } else {
    numBytes
  }
  if (memoryForTask.contains(taskAttemptId)) {
    memoryForTask(taskAttemptId) -= memoryToFree
    if (memoryForTask(taskAttemptId) <= 0) {
      memoryForTask.remove(taskAttemptId)
    }
  }
  lock.notifyAll()  // CRITICAL: Wake waiting tasks!
}
```

#### TaskMemoryManager.cleanUpAllAllocatedMemory (lines 528-556)

Called when a task completes:

```java
// File: core/src/main/java/org/apache/spark/memory/TaskMemoryManager.java
public long cleanUpAllAllocatedMemory() {
  synchronized (this) {
    for (MemoryConsumer c: consumers) {
      if (c != null && c.getUsed() > 0) {
        logger.debug("unreleased {} memory from {}", Utils.bytesToString(c.getUsed()), c);
      }
    }
    consumers.clear();

    for (MemoryBlock page : pageTable) {
      if (page != null) {
        page.pageNumber = MemoryBlock.FREED_IN_TMM_PAGE_NUMBER;
        memoryManager.tungstenMemoryAllocator().free(page);
      }
    }
    Arrays.fill(pageTable, null);
  }

  // Release memory not used by any consumer
  memoryManager.releaseExecutionMemory(acquiredButNotUsed, taskAttemptId, tungstenMemoryMode);

  return memoryManager.releaseAllExecutionMemoryForTask(taskAttemptId);
}
```

### 6. Synchronization Mechanisms and Potential Deadlocks

#### Synchronization Hierarchy

```mermaid
graph TD
    A[MemoryManager instance lock] --> B[ExecutionMemoryPool operations]
    A --> C[StorageMemoryPool operations]
    A --> D[Storage/Execution pool size changes]

    E[TaskMemoryManager instance lock] --> F[Consumer registration]
    E --> G[Page table operations]

    H[MemoryStore entries lock] --> I[Block entry operations]

    A --> J[wait/notifyAll for task coordination]

    style A fill:#f9f,stroke:#333,stroke-width:2px
    style J fill:#ff9,stroke:#333,stroke-width:2px
```

#### Critical Synchronization Points

1. **MemoryManager as global lock** - All pool operations are synchronized on the MemoryManager instance:
   ```scala
   // UnifiedMemoryManager.scala:134
   override private[memory] def acquireExecutionMemory(...): Long = synchronized {
   ```

2. **TaskMemoryManager local lock** - Per-task operations:
   ```java
   // TaskMemoryManager.java:167
   synchronized (this) {
     long got = memoryManager.acquireExecutionMemory(required, taskAttemptId, mode);
   ```

3. **Wait/NotifyAll pattern** - For 1/2N enforcement:
   ```scala
   // ExecutionMemoryPool.scala:142
   lock.wait()  // Block until memory freed

   // ExecutionMemoryPool.scala:171
   lock.notifyAll()  // Wake all waiters when memory released
   ```

#### Deadlock Prevention Rules

**Critical Rule from MemoryConsumer.java (lines 76-77):**
```java
/**
 * Note: In order to avoid possible deadlock, should not call acquireMemory() from spill().
 */
public abstract long spill(long size, MemoryConsumer trigger) throws IOException;
```

**Why this prevents deadlocks:**

1. **Scenario without rule:** Task A holds TMM lock, calls spill() -> spill() calls acquireMemory() -> acquireMemory() waits for MemoryManager lock -> Task B holds MemoryManager lock waiting for TMM lock -> DEADLOCK

2. **With rule:** spill() only releases memory (via freeMemory()), never acquires. This ensures no circular wait.

#### Lock Ordering (Implicit)

1. TaskMemoryManager lock acquired first
2. MemoryManager lock acquired second
3. MemoryStore entries lock acquired last

This ordering is maintained throughout the codebase to prevent deadlocks.

#### Race Condition Handling (SPARK-35486)

```java
// TaskMemoryManager.java:269-274
// When our spill handler releases memory, ExecutionMemoryPool#releaseMemory() will
// immediately notify other tasks that memory has been freed, and they may acquire the
// newly-freed memory before we have a chance to do so. Therefore we may not be able
// to acquire all the memory that was just spilled.
return memoryManager.acquireExecutionMemory(requested, taskAttemptId, mode);
```

---

## Code References

| Component | File Path | Key Line Numbers |
|-----------|-----------|------------------|
| UnifiedMemoryManager | `/core/src/main/scala/org/apache/spark/memory/UnifiedMemoryManager.scala` | 58-204 (class), 134-204 (acquireExecutionMemory), 258-491 (companion object) |
| ExecutionMemoryPool | `/core/src/main/scala/org/apache/spark/memory/ExecutionMemoryPool.scala` | 43-184 (entire file), 92-149 (acquireMemory with 1/2N), 154-172 (releaseMemory) |
| StorageMemoryPool | `/core/src/main/scala/org/apache/spark/memory/StorageMemoryPool.scala` | 35-140 (entire file), 73-104 (acquireMemory), 126-139 (freeSpaceToShrinkPool) |
| TaskMemoryManager | `/core/src/main/java/org/apache/spark/memory/TaskMemoryManager.java` | 56-586 (entire file), 159-238 (acquireExecutionMemory), 249-296 (trySpillAndAcquire), 528-556 (cleanUpAllAllocatedMemory) |
| MemoryConsumer | `/core/src/main/java/org/apache/spark/memory/MemoryConsumer.java` | 32-160 (entire file), 66-84 (spill interface with deadlock warning) |
| ShuffleExternalSorter | `/core/src/main/java/org/apache/spark/shuffle/sort/ShuffleExternalSorter.java` | 73-480 (entire file), 300-314 (spill), 335-347 (freeMemory) |
| ExternalAppendOnlyMap | `/core/src/main/scala/org/apache/spark/util/collection/ExternalAppendOnlyMap.scala` | 56-633 (entire file), 186-210 (spill/forceSpill) |
| Spillable | `/core/src/main/scala/org/apache/spark/util/collection/Spillable.scala` | 29-161 (entire file), 86-112 (maybeSpill), 118-132 (spill callback) |
| MemoryManager | `/core/src/main/scala/org/apache/spark/memory/MemoryManager.scala` | 39-282 (entire file), 117-121 (acquireExecutionMemory signature), 126-135 (releaseExecutionMemory) |
| MemoryPool | `/core/src/main/scala/org/apache/spark/memory/MemoryPool.scala` | 30-71 (entire file) |
| MemoryStore | `/core/src/main/scala/org/apache/spark/storage/memory/MemoryStore.scala` | 82-959 (entire file), 472-567 (evictBlocksToFreeSpace) |
| UnmanagedMemoryConsumer | `/core/src/main/scala/org/apache/spark/memory/UnmanagedMemoryConsumer.scala` | 28-72 (entire file) |

---

## Architecture Diagrams

### Complete Memory Flow Architecture

```mermaid
graph TB
    subgraph "Per-Task Layer"
        MC1[MemoryConsumer 1<br/>ShuffleExternalSorter]
        MC2[MemoryConsumer 2<br/>ExternalAppendOnlyMap]
        MC3[MemoryConsumer N<br/>...]
        TMM[TaskMemoryManager]

        MC1 --> TMM
        MC2 --> TMM
        MC3 --> TMM
    end

    subgraph "Global Memory Management"
        UMM[UnifiedMemoryManager]

        subgraph "Execution Pool"
            EPool[ExecutionMemoryPool]
            TaskMem[Task Memory Map<br/>taskId -> bytes]
        end

        subgraph "Storage Pool"
            SPool[StorageMemoryPool]
            MS[MemoryStore]
            Blocks[Cached Blocks<br/>LinkedHashMap LRU]
        end

        UMM --> EPool
        UMM --> SPool
        EPool --> TaskMem
        SPool --> MS
        MS --> Blocks
    end

    subgraph "Unmanaged Memory"
        UMC[UnmanagedMemoryConsumers<br/>e.g., RocksDB]
        Poller[Polling Thread]
        UMC --> Poller
        Poller --> UMM
    end

    TMM --> UMM

    classDef pool fill:#e1f5fe,stroke:#01579b
    classDef consumer fill:#fff3e0,stroke:#e65100
    classDef manager fill:#f3e5f5,stroke:#4a148c

    class EPool,SPool pool
    class MC1,MC2,MC3,UMC consumer
    class TMM,UMM manager
```

### Spill Decision Flow

```mermaid
flowchart TD
    A[Memory Request] --> B{Enough free<br/>in pool?}
    B -->|Yes| C[Grant memory]
    B -->|No| D{Can reclaim<br/>from storage?}
    D -->|Yes| E[Evict storage blocks]
    E --> F{Enough now?}
    F -->|Yes| C
    F -->|No| G
    D -->|No| G{Current task has<br/>1/2N minimum?}
    G -->|No| H[wait on lock]
    H --> I[Woken by notifyAll]
    I --> B
    G -->|Yes| J{Other consumers<br/>have memory?}
    J -->|Yes| K[Spill other consumer]
    K --> L[Consumer calls freeMemory]
    L --> M[releaseMemory + notifyAll]
    M --> B
    J -->|No| N[Return partial grant<br/>or throw OOM]
```

### State Transitions During Memory Pressure

```mermaid
stateDiagram-v2
    [*] --> Requesting: Task needs memory

    Requesting --> Granted: Sufficient free memory
    Requesting --> WaitingFor1_2N: Below 1/2N minimum
    Requesting --> SpillingOthers: Above 1/2N, need more

    WaitingFor1_2N --> Requesting: notifyAll received

    SpillingOthers --> ConsumerSpilling: Select victim consumer
    ConsumerSpilling --> MemoryReleased: spill() completes
    MemoryReleased --> SpillingOthers: Still need more
    MemoryReleased --> Requesting: Try acquire again

    Granted --> [*]: Task continues

    note right of WaitingFor1_2N
        Task blocks via wait()
        until other tasks release
        or complete
    end note

    note right of SpillingOthers
        TaskMemoryManager iterates
        through consumers by size
    end note
```

Now THAT documentation is clean as the church floor on Easter Sunday, honey child! Every memory operation flows through proper channels, and the 1/2N guarantee keeps everyone fed at the table. Glory!
