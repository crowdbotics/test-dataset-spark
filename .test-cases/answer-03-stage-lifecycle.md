# Stage Object Lifecycle in Apache Spark DAGScheduler

## Executive Summary

The Stage object in Apache Spark represents a fundamental unit of execution within the DAGScheduler. A Stage encapsulates a set of parallel tasks that compute the same function, bounded by shuffle dependencies. This document provides a comprehensive analysis of the complete Stage lifecycle from creation through cleanup, with particular attention to the handling of indeterminate stages where map outputs may vary between attempts.

### Key Components

The Stage lifecycle involves several interconnected systems:

1. **Stage Creation and DAG Building**: The `getOrCreateShuffleMapStage` and `getOrCreateParentStages` methods construct the stage DAG by recursively traversing RDD dependencies. When a shuffle dependency is encountered, a new `ShuffleMapStage` is created; otherwise, operations are pipelined within the same stage.

2. **Stage Tracking Data Structures**: Three primary HashMaps maintain stage state:
   - `stageIdToStage`: Maps stage IDs to Stage objects (both ShuffleMapStage and ResultStage)
   - `shuffleIdToMapStage`: Maps shuffle dependency IDs to their producing ShuffleMapStage
   - `jobIdToStageIds`: Tracks which stages belong to which jobs for cleanup coordination

3. **Stage Attempts and Retries**: Each Stage maintains a `nextAttemptId` counter. When a stage fails (e.g., due to FetchFailure), it can be retried up to `maxConsecutiveStageAttempts` times. The `makeNewStageAttempt` method creates a new StageInfo with an incremented attempt ID while reusing the same Stage object.

4. **Indeterminate Stage Handling**: Stages built on RDDs with `DeterministicLevel.INDETERMINATE` output require special handling. The `shuffleMergeId` mechanism (incremented via `newShuffleMergeState()`) ensures that shuffle merge operations from different attempts are properly isolated. When an indeterminate stage must be retried, all downstream stages are rolled back via `rollbackSucceedingStages`.

5. **Cache Visibility Tracking**: The `cacheLocs` HashMap tracks cached RDD partition locations. When `RDD_CACHE_VISIBILITY_TRACKING_ENABLED` is true, cache blocks are only visible after successful task completion, preventing inconsistent data access during stage recomputation.

6. **Cleanup and Memory Management**: The `ContextCleaner` uses weak references to detect when Spark objects (RDDs, ShuffleDependencies, Broadcasts) become unreachable. It then triggers cleanup of associated shuffle data, cached blocks, and removes entries from tracking data structures like `shuffleIdToMapStage`. The `cleanupStateForJobAndIndependentStages` method removes stages when no remaining jobs depend on them.

### Critical Design Decisions

- **Stage Reuse vs. Recreation**: Stage objects are reused across attempts within the same job; new Stage objects are only created when stages are needed by new jobs after cleanup.
- **Indeterminate Rollback**: When checksum mismatches are detected in indeterminate stages, all succeeding stages must be rolled back to prevent data corruption.
- **Lazy Cleanup**: Stages remain in memory until no active jobs reference them, enabling efficient stage reuse across jobs.

---

## Detailed Answer

### 1. Stage DAG Construction: getOrCreateShuffleMapStage and getOrCreateParentStages

The stage DAG is built lazily when jobs are submitted. The entry points for stage creation are:

#### getOrCreateShuffleMapStage (DAGScheduler.scala:471-493)

```scala
private def getOrCreateShuffleMapStage(
    shuffleDep: ShuffleDependency[_, _, _],
    firstJobId: Int): ShuffleMapStage = {
  shuffleIdToMapStage.get(shuffleDep.shuffleId) match {
    case Some(stage) =>
      stage

    case None =>
      // Create stages for all missing ancestor shuffle dependencies.
      getMissingAncestorShuffleDependencies(shuffleDep.rdd).foreach { dep =>
        if (!shuffleIdToMapStage.contains(dep.shuffleId)) {
          createShuffleMapStage(dep, firstJobId)
        }
      }
      // Finally, create a stage for the given shuffle dependency.
      createShuffleMapStage(shuffleDep, firstJobId)
  }
}
```

This method implements a **memoization pattern**: if a ShuffleMapStage already exists for the given shuffle dependency, it returns the existing stage. Otherwise, it first creates all ancestor shuffle stages (bottom-up) before creating the requested stage.

#### getOrCreateParentStages (DAGScheduler.scala:671-676)

```scala
private def getOrCreateParentStages(shuffleDeps: HashSet[ShuffleDependency[_, _, _]],
    firstJobId: Int): List[Stage] = {
  shuffleDeps.map { shuffleDep =>
    getOrCreateShuffleMapStage(shuffleDep, firstJobId)
  }.toList
}
```

This method is called during both `createShuffleMapStage` and `createResultStage` to establish parent-child relationships in the stage DAG.

#### createShuffleMapStage (DAGScheduler.scala:517-546)

```scala
def createShuffleMapStage[K, V, C](
    shuffleDep: ShuffleDependency[K, V, C], jobId: Int): ShuffleMapStage = {
  val rdd = shuffleDep.rdd
  val (shuffleDeps, resourceProfiles) = getShuffleDependenciesAndResourceProfiles(rdd)
  val resourceProfile = mergeResourceProfilesForStage(resourceProfiles)
  // ... validation checks ...
  val numTasks = rdd.partitions.length
  val parents = getOrCreateParentStages(shuffleDeps, jobId)
  val id = nextStageId.getAndIncrement()
  val stage = new ShuffleMapStage(
    id, rdd, numTasks, parents, jobId, rdd.creationSite, shuffleDep, mapOutputTracker,
    resourceProfile.id)

  stageIdToStage(id) = stage
  shuffleIdToMapStage(shuffleDep.shuffleId) = stage
  updateJobIdStageIdMaps(jobId, stage)
  // ... register with mapOutputTracker ...
  stage
}
```

### 2. Stage Tracking Data Structures

The DAGScheduler maintains three critical data structures for stage management:

#### stageIdToStage (DAGScheduler.scala:153)
```scala
private[scheduler] val stageIdToStage = new HashMap[Int, Stage]
```
- **Purpose**: Primary registry for all active Stage objects
- **Scope**: Contains both ShuffleMapStage and ResultStage instances
- **Lifecycle**: Entries added during stage creation, removed during job cleanup

#### shuffleIdToMapStage (DAGScheduler.scala:160)
```scala
private[scheduler] val shuffleIdToMapStage = new HashMap[Int, ShuffleMapStage]
```
- **Purpose**: Maps shuffle dependency IDs to their producing stages
- **Scope**: Only ShuffleMapStage instances
- **Key Use**: Enables stage reuse when multiple jobs need the same shuffle data
- **Comment from code**: "Only includes stages that are part of currently running job"

#### jobIdToStageIds (DAGScheduler.scala:152)
```scala
private[scheduler] val jobIdToStageIds = new HashMap[Int, HashSet[Int]]
```
- **Purpose**: Tracks stage membership per job for cleanup coordination
- **Population**: Via `updateJobIdStageIdMaps` during stage creation
- **Key Use**: Determines which stages can be cleaned when a job completes

#### Relationship Diagram

```mermaid
graph TD
    subgraph "Data Structures"
        A[jobIdToStageIds<br/>HashMap&lt;Int, HashSet&lt;Int&gt;&gt;]
        B[stageIdToStage<br/>HashMap&lt;Int, Stage&gt;]
        C[shuffleIdToMapStage<br/>HashMap&lt;Int, ShuffleMapStage&gt;]
    end

    subgraph "Stage Types"
        D[ShuffleMapStage]
        E[ResultStage]
    end

    A -->|"stage IDs"| B
    B -->|"contains"| D
    B -->|"contains"| E
    C -->|"contains"| D

    D -->|"shuffleDep.shuffleId"| C
    D -->|"stage.id"| B
    E -->|"stage.id"| B
```

### 3. Stage Attempts and Retry Handling

#### Stage Attempt Tracking (Stage.scala:71-74)

```scala
/** The ID to use for the next new attempt for this stage. */
private var nextAttemptId: Int = 0
private[scheduler] def getNextAttemptId: Int = nextAttemptId
```

Each Stage maintains its own attempt counter. Unlike stages themselves, **Stage objects are reused across attempts** - only the StageInfo is recreated.

#### Creating New Attempts (Stage.scala:128-137)

```scala
def makeNewStageAttempt(
    numPartitionsToCompute: Int,
    taskLocalityPreferences: Seq[Seq[TaskLocation]] = Seq.empty): Unit = {
  val metrics = new TaskMetrics
  metrics.register(rdd.sparkContext)
  _latestInfo = StageInfo.fromStage(
    this, nextAttemptId, Some(numPartitionsToCompute), metrics, taskLocalityPreferences,
    resourceProfileId = resourceProfileId)
  nextAttemptId += 1
}
```

This method is called in `submitMissingTasks` (DAGScheduler.scala:1644) before submitting tasks.

#### Failure Tracking (Stage.scala:113)

```scala
val failedAttemptIds = new HashSet[Int]
```

Failed attempt IDs are tracked to enforce the `maxConsecutiveStageAttempts` limit (default: 4).

#### Retry Flow on FetchFailure (DAGScheduler.scala:2213-2251)

```scala
case FetchFailed(bmAddress, shuffleId, _, mapIndex, reduceId, failureMessage) =>
  val failedStage = stageIdToStage(task.stageId)
  val mapStage = shuffleIdToMapStage(shuffleId)
  // ... validation ...
  failedStage.failedAttemptIds.add(task.stageAttemptId)

  val shouldAbortStage =
    failedStage.failedAttemptIds.size >= maxConsecutiveStageAttempts ||
    disallowStageRetryForTest

  if (runningStages.contains(failedStage)) {
    markStageAsFinished(failedStage, errorMessage = Some(failureMessage),
      willRetry = !shouldAbortStage)
  }
  // ... handle map output unregistration and stage resubmission ...
```

### 4. Indeterminate Stages: shuffleMergeId and newShuffleMergeState()

#### DeterministicLevel (RDD.scala:2193-2207)

```scala
object DeterministicLevel extends Enumeration {
  val DETERMINATE, UNORDERED, INDETERMINATE = Value
}
```

An RDD is `INDETERMINATE` when its output can differ between runs (e.g., operations on data from external sources with non-deterministic ordering).

#### Stage.isIndeterminate (Stage.scala:159-161)

```scala
def isIndeterminate: Boolean = {
  rdd.outputDeterministicLevel == DeterministicLevel.INDETERMINATE
}
```

#### shuffleMergeId and newShuffleMergeState (Dependency.scala:160-200)

```scala
/**
 * shuffleMergeId is used to uniquely identify merging process of shuffle
 * by an indeterminate stage attempt.
 */
private[this] var _shuffleMergeId: Int = 0

def shuffleMergeId: Int = _shuffleMergeId

def newShuffleMergeState(): Unit = {
  _shuffleMergeFinalized = false
  mergerLocs = Nil
  _shuffleMergeId += 1
  finalizeTask = None
  shufflePushCompleted.clear()
}
```

The `shuffleMergeId` provides versioning for shuffle merge operations. When an indeterminate stage is retried, `newShuffleMergeState()` is called to:
1. Reset the finalization flag
2. Clear merger locations
3. **Increment the shuffleMergeId** to isolate new merge results from previous attempts
4. Clear the push completion tracking

#### Handling Indeterminate Stage Retry (DAGScheduler.scala:1563-1586)

```scala
case sms: ShuffleMapStage if !sms.isAvailable =>
  if (!sms.shuffleDep.checksumMismatchFullRetryEnabled && stage.isIndeterminate) {
    if (sms.getNextAttemptId > 0) {
      val stagesToRollback = collectSucceedingStages(sms)
      filterAndAbortUnrollbackableStages(stagesToRollback)
      // ... check if any active jobs remain ...
    }
    mapOutputTracker.unregisterAllMapAndMergeOutput(sms.shuffleDep.shuffleId)
    sms.shuffleDep.newShuffleMergeState()
  }
```

#### Rollback Mechanism (DAGScheduler.scala:1906-1934)

```scala
private[scheduler] def rollbackSucceedingStages(mapStage: ShuffleMapStage): Unit = {
  val stagesToRollback = collectSucceedingStages(mapStage).filterNot(_ == mapStage)
  val stagesCanRollback = filterAndAbortUnrollbackableStages(stagesToRollback)
  // ... check active jobs ...
  stagesToRollback.toSeq.sortBy(!runningStages.contains(_)).foreach {
    case sms: ShuffleMapStage =>
      rollbackShuffleMapStage(sms, "rolling back due to indeterminate " +
        s"output of shuffle map stage $mapStage")
      sms.markAsRollingBack()

    case rs: ResultStage =>
      rs.markAsRollingBack()
  }
}
```

```mermaid
sequenceDiagram
    participant SMS as ShuffleMapStage
    participant DAG as DAGScheduler
    participant MOT as MapOutputTracker
    participant SD as ShuffleDependency

    Note over SMS: Indeterminate stage<br/>needs retry

    SMS->>DAG: FetchFailed detected
    DAG->>DAG: collectSucceedingStages()
    DAG->>DAG: filterAndAbortUnrollbackableStages()

    loop For each stage to rollback
        DAG->>DAG: rollbackShuffleMapStage()
        DAG->>MOT: unregisterAllMapAndMergeOutput()
        DAG->>SD: newShuffleMergeState()
        Note over SD: shuffleMergeId++
    end

    DAG->>DAG: Resubmit stages
```

### 5. RDD Cache Visibility Tracking

#### Configuration (config/package.scala:2811-2820)

```scala
private[spark] val RDD_CACHE_VISIBILITY_TRACKING_ENABLED =
  ConfigBuilder("spark.rdd.cache.visibilityTracking.enabled")
    .internal()
    .doc("Set to be true to enabled RDD cache block's visibility status. Once it's enabled," +
      " a RDD cache block can be used only when it's marked as visible. And a RDD block will be" +
      " marked as visible only when one of the tasks generating the cache block finished" +
      " successfully. This is relevant in context of consistent accumulator status.")
    .version("3.5.0")
    .booleanConf
    .createWithDefault(false)
```

#### cacheLocs Data Structure (DAGScheduler.scala:180-190)

```scala
/**
 * Contains the locations that each RDD's partitions are cached on. This map's keys are RDD ids
 * and its values are arrays indexed by partition numbers. Each array value is the set of
 * locations where that RDD partition is cached.
 *
 * All accesses to this map should be guarded by synchronizing on it (see SPARK-4454).
 */
private val cacheLocs = new HashMap[Int, IndexedSeq[Seq[TaskLocation]]]
```

#### getCacheLocs Implementation (DAGScheduler.scala:442-460)

```scala
def getCacheLocs(rdd: RDD[_]): IndexedSeq[Seq[TaskLocation]] = rdd.stateLock.synchronized {
  cacheLocs.synchronized {
    if (!cacheLocs.contains(rdd.id)) {
      val locs: IndexedSeq[Seq[TaskLocation]] = if (rdd.getStorageLevel == StorageLevel.NONE) {
        IndexedSeq.fill(rdd.partitions.length)(Nil)
      } else {
        val blockIds =
          rdd.partitions.indices.map(index => RDDBlockId(rdd.id, index)).toArray[BlockId]
        blockManagerMaster.getLocations(blockIds).map { bms =>
          bms.map(bm => TaskLocation(bm.host, bm.executorId))
        }
      }
      cacheLocs(rdd.id) = locs
    }
    cacheLocs(rdd.id)
  }
}
```

#### Impact on Stage Recomputation (DAGScheduler.scala:775-776)

```scala
val rddHasUncachedPartitions = try {
  getCacheLocs(rdd).contains(Nil)
```

This check in `getMissingParentStages` determines whether cached data can be reused or if parent stages need recomputation.

### 6. Cleanup Process and ContextCleaner

#### ContextCleaner Architecture (ContextCleaner.scala:65-67)

```scala
private[spark] class ContextCleaner(
    sc: SparkContext,
    shuffleDriverComponents: ShuffleDriverComponents) extends Logging {
```

The ContextCleaner runs as a daemon thread that monitors weak references to Spark objects.

#### Cleanup Task Types (ContextCleaner.scala:38-44)

```scala
private sealed trait CleanupTask
private case class CleanRDD(rddId: Int) extends CleanupTask
private case class CleanShuffle(shuffleId: Int) extends CleanupTask
private case class CleanBroadcast(broadcastId: Long) extends CleanupTask
private case class CleanAccum(accId: Long) extends CleanupTask
private case class CleanCheckpoint(rddId: Int) extends CleanupTask
private case class CleanSparkListener(listener: SparkListener) extends CleanupTask
```

#### Weak Reference Mechanism (ContextCleaner.scala:52-57)

```scala
private class CleanupTaskWeakReference(
    val task: CleanupTask,
    referent: AnyRef,
    referenceQueue: ReferenceQueue[AnyRef])
  extends WeakReference(referent, referenceQueue)
```

When objects become weakly reachable (no strong references), the JVM enqueues them in the reference queue.

#### Shuffle Registration for Cleanup (Dependency.scala:252)

```scala
_rdd.sparkContext.cleaner.foreach(_.registerShuffleForCleanup(this))
```

ShuffleDependencies are automatically registered for cleanup upon creation.

#### doCleanupShuffle (ContextCleaner.scala:235-251)

```scala
def doCleanupShuffle(shuffleId: Int, blocking: Boolean): Unit = {
  try {
    if (mapOutputTrackerMaster.containsShuffle(shuffleId)) {
      logDebug("Cleaning shuffle " + shuffleId)
      shuffleDriverComponents.removeShuffle(shuffleId, blocking)
      mapOutputTrackerMaster.unregisterShuffle(shuffleId)
      listeners.asScala.foreach(_.shuffleCleaned(shuffleId))
    }
  } catch {
    case e: Exception => logError(...)
  }
}
```

#### cleanupStateForJobAndIndependentStages (DAGScheduler.scala:866-920)

```scala
private def cleanupStateForJobAndIndependentStages(job: ActiveJob): Unit = {
  val registeredStages = jobIdToStageIds.get(job.jobId)
  // ...
  stageIdToStage.filter {
    case (stageId, _) => registeredStages.get.contains(stageId)
  }.foreach {
    case (stageId, stage) =>
      val jobSet = stage.jobIds
      // ...
      def removeStage(stageId: Int): Unit = {
        for (stage <- stageIdToStage.get(stageId)) {
          if (runningStages.contains(stage)) {
            runningStages -= stage
          }
          for ((k, v) <- shuffleIdToMapStage.find(_._2 == stage)) {
            shuffleIdToMapStage.remove(k)
          }
          if (waitingStages.contains(stage)) {
            waitingStages -= stage
          }
          if (failedStages.contains(stage)) {
            failedStages -= stage
          }
        }
        stageIdToStage -= stageId
      }

      jobSet -= job.jobId
      if (jobSet.isEmpty) { // no other job needs this stage
        removeStage(stageId)
      }
    }
  }
  jobIdToStageIds -= job.jobId
  jobIdToActiveJob -= job.jobId
  activeJobs -= job
}
```

```mermaid
flowchart TD
    A[Job Completes] --> B{All Tasks<br/>Succeeded?}
    B -->|Yes| C[cleanupStateForJobAndIndependentStages]
    B -->|No| D[failJobAndIndependentStages]

    C --> E[Get registered stages<br/>from jobIdToStageIds]
    E --> F{For each stage}

    F --> G[Remove job from<br/>stage.jobIds]
    G --> H{stage.jobIds<br/>empty?}

    H -->|Yes| I[removeStage]
    H -->|No| J[Keep stage<br/>for other jobs]

    I --> K[Remove from<br/>runningStages]
    I --> L[Remove from<br/>shuffleIdToMapStage]
    I --> M[Remove from<br/>waitingStages]
    I --> N[Remove from<br/>failedStages]
    I --> O[Remove from<br/>stageIdToStage]

    F --> P{More stages?}
    P -->|Yes| F
    P -->|No| Q[Cleanup job maps]

    Q --> R[Remove from<br/>jobIdToStageIds]
    Q --> S[Remove from<br/>jobIdToActiveJob]
    Q --> T[Remove from<br/>activeJobs]
```

### Memory Leak Prevention

The design prevents memory leaks through several mechanisms:

1. **Reference Counting via jobIds**: Each Stage tracks which jobs use it. Stages are only removed when `jobIds` becomes empty.

2. **Weak References in ContextCleaner**: ShuffleDependency objects are tracked via weak references. When application code releases references, cleanup is triggered.

3. **Periodic GC Triggering** (ContextCleaner.scala:132-133):
```scala
periodicGCService.scheduleAtFixedRate(() => System.gc(),
  periodicGCInterval, periodicGCInterval, TimeUnit.SECONDS)
```

4. **Explicit Cleanup Paths**: Job completion always triggers `cleanupStateForJobAndIndependentStages`, ensuring stages don't linger indefinitely.

---

## Code References

| Component | File Path | Line Numbers |
|-----------|-----------|--------------|
| Stage base class | `/core/src/main/scala/org/apache/spark/scheduler/Stage.scala` | 56-172 |
| ShuffleMapStage | `/core/src/main/scala/org/apache/spark/scheduler/ShuffleMapStage.scala` | 37-97 |
| ResultStage | `/core/src/main/scala/org/apache/spark/scheduler/ResultStage.scala` | 30-68 |
| StageInfo | `/core/src/main/scala/org/apache/spark/scheduler/StageInfo.scala` | 31-125 |
| DAGScheduler data structures | `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` | 152-172 |
| getOrCreateShuffleMapStage | `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` | 471-493 |
| getOrCreateParentStages | `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` | 671-676 |
| createShuffleMapStage | `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` | 517-546 |
| createResultStage | `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` | 647-665 |
| getMissingParentStages | `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` | 765-811 |
| updateJobIdStageIdMaps | `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` | 846-858 |
| cleanupStateForJobAndIndependentStages | `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` | 866-920 |
| submitMissingTasks | `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` | 1555-1700 |
| handleTaskCompletion (FetchFailed) | `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` | 2213-2280 |
| rollbackSucceedingStages | `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` | 1906-1934 |
| rollbackShuffleMapStage | `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` | 1947-1963 |
| getCacheLocs | `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` | 442-460 |
| ShuffleDependency | `/core/src/main/scala/org/apache/spark/Dependency.scala` | 84-254 |
| shuffleMergeId & newShuffleMergeState | `/core/src/main/scala/org/apache/spark/Dependency.scala` | 160-200 |
| ContextCleaner | `/core/src/main/scala/org/apache/spark/ContextCleaner.scala` | 65-324 |
| DeterministicLevel | `/core/src/main/scala/org/apache/spark/rdd/RDD.scala` | 2193-2207 |
| RDD_CACHE_VISIBILITY_TRACKING_ENABLED | `/core/src/main/scala/org/apache/spark/internal/config/package.scala` | 2811-2820 |

---

## Architecture Diagrams

### Complete Stage Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Created: createShuffleMapStage/<br/>createResultStage

    Created --> Registered: Add to stageIdToStage<br/>& shuffleIdToMapStage

    Registered --> Waiting: getMissingParentStages<br/>returns non-empty
    Registered --> Running: submitMissingTasks

    Waiting --> Running: Parents complete

    Running --> Completed: All tasks succeed
    Running --> Failed: Task failures exceed<br/>maxConsecutiveStageAttempts
    Running --> Waiting: FetchFailed,<br/>stage resubmitted

    Completed --> Cleanup: cleanupStateForJobAndIndependentStages
    Failed --> Cleanup: Job aborted

    Cleanup --> [*]: Stage removed from<br/>all data structures

    note right of Running
        makeNewStageAttempt()
        increments nextAttemptId
    end note

    note right of Waiting
        For indeterminate stages:
        newShuffleMergeState()
        increments shuffleMergeId
    end note
```

### Stage DAG Construction Flow

```mermaid
flowchart TB
    subgraph "Job Submission"
        A[submitJob] --> B[createResultStage]
    end

    subgraph "ResultStage Creation"
        B --> C[getShuffleDependenciesAndResourceProfiles]
        C --> D[getOrCreateParentStages]
        D --> E[For each ShuffleDependency]
    end

    subgraph "ShuffleMapStage Creation"
        E --> F[getOrCreateShuffleMapStage]
        F --> G{Stage exists in<br/>shuffleIdToMapStage?}
        G -->|Yes| H[Return existing stage]
        G -->|No| I[getMissingAncestorShuffleDependencies]
        I --> J[Create ancestor stages<br/>recursively]
        J --> K[createShuffleMapStage]
        K --> L[Add to stageIdToStage]
        K --> M[Add to shuffleIdToMapStage]
        K --> N[updateJobIdStageIdMaps]
    end

    subgraph "Registration"
        L --> O[Stage ready for scheduling]
        M --> O
        N --> O
    end
```

### Indeterminate Stage Rollback

```mermaid
flowchart TD
    A[Checksum mismatch detected<br/>in ShuffleMapStage] --> B{Is stage<br/>indeterminate?}

    B -->|No| C[Continue normal<br/>task completion]
    B -->|Yes| D[rollbackSucceedingStages]

    D --> E[collectSucceedingStages]
    E --> F[filterAndAbortUnrollbackableStages]

    F --> G{Any active jobs<br/>remaining?}
    G -->|No| H[All jobs aborted,<br/>no rollback needed]
    G -->|Yes| I[Sort stages:<br/>running first]

    I --> J{For each stage}
    J --> K{Stage type?}

    K -->|ShuffleMapStage| L[rollbackShuffleMapStage]
    L --> M[cancelStageAndTryResubmit]
    L --> N[unregisterAllMapAndMergeOutput]
    L --> O[newShuffleMergeState]
    L --> P[markAsRollingBack]

    K -->|ResultStage| Q[markAsRollingBack]

    M --> R{More stages?}
    N --> R
    O --> R
    P --> R
    Q --> R

    R -->|Yes| J
    R -->|No| S[Stages resubmitted<br/>with clean slate]
```
