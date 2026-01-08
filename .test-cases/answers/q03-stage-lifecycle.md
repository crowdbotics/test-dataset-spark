# Complete Lifecycle of a Stage Object in Apache Spark

## Executive Summary

### Overview
The Stage object in Apache Spark represents a set of parallel tasks that compute the same function as part of a job's execution. The DAGScheduler manages stage lifecycles from creation through cleanup, with special handling for indeterminate stages where map outputs can change between attempts. Understanding this lifecycle is critical for debugging performance issues, handling failures, and preventing memory leaks in long-running applications.

### Key Concepts

**Stage Types:**
- **ShuffleMapStage**: Intermediate stages that produce shuffle output for downstream stages
- **ResultStage**: Final stages that compute action results (e.g., count(), save())

**Stage Identity and Tracking:**
Stages are tracked through three primary data structures in DAGScheduler:
1. `stageIdToStage: HashMap[Int, Stage]` - Maps stage IDs to Stage objects
2. `shuffleIdToMapStage: HashMap[Int, ShuffleMapStage]` - Maps shuffle IDs to their producing stages
3. `jobIdToStageIds: HashMap[Int, HashSet[Int]]` - Maps jobs to their dependent stages

**Stage Attempts:**
Each Stage object can be re-executed multiple times due to failures. The Stage maintains:
- `nextAttemptId`: Counter for the next attempt
- `failedAttemptIds`: Set of failed attempt IDs to prevent endless retries
- `_latestInfo`: StageInfo object for the most recent attempt
- Stage objects themselves are **NOT** recreated for retries; the same Stage object is reused with a new attempt ID

### Indeterminate Stages

**Definition:**
A stage is indeterminate when `rdd.outputDeterministicLevel == DeterministicLevel.INDETERMINATE`. This occurs with operations like sampling or when RDD transformations produce non-deterministic outputs. Indeterminate stages may produce different results when re-executed.

**Key Properties:**
- `isIndeterminate`: Stage's RDD has indeterminate output
- `isStageIndeterminate`: Stage is not checkpointed AND has detected checksum mismatches
- `isChecksumMismatched`: Different attempts produced different data (detected via checksums)
- `maxAttemptIdToIgnore`: Prevents completing stage with inconsistent data from old attempts

**Shuffle Merge Handling:**
For indeterminate stages, the `shuffleMergeId` counter in ShuffleDependency uniquely identifies each merge attempt:
```scala
// ShuffleDependency.scala lines 163-165
private[this] var _shuffleMergeId: Int = 0
def shuffleMergeId: Int = _shuffleMergeId
```

The `newShuffleMergeState()` method resets shuffle merge state and increments the merge ID:
```scala
// ShuffleDependency.scala lines 194-200
def newShuffleMergeState(): Unit = {
  _shuffleMergeFinalized = false
  mergerLocs = Nil
  _shuffleMergeId += 1
  finalizeTask = None
  shufflePushCompleted.clear()
}
```

This is invoked when resubmitting indeterminate stages to ensure old merge results don't interfere with new attempts.

### Cache Visibility Tracking

**RDD_CACHE_VISIBILITY_TRACKING_ENABLED:**
When enabled (`trackingCacheVisibility` flag), Spark tracks which RDD partitions are cached and visible:
- `cacheLocs: HashMap[Int, IndexedSeq[Seq[TaskLocation]]]` - Maps RDD IDs to cached partition locations
- Updated via `getCacheLocs()` which queries BlockManagerMaster for storage locations
- Cleared on stage failures via `clearCacheLocs()` to force re-evaluation
- Affects task locality preferences and stage recomputation decisions

**Impact on Stage Recomputation:**
When a stage fails and must recompute:
1. Cache locations are cleared to avoid stale locality data
2. Tasks check if partitions are still cached before recomputation
3. If caches are lost (executor failure), stages must recompute from scratch or fetch from shuffle outputs

### Cleanup and Memory Management

**ContextCleaner Role:**
The ContextCleaner uses weak references to automatically clean up:
- RDD cache data (via `doCleanupRDD`)
- Shuffle outputs (via `doCleanupShuffle`)
- Broadcast variables
- Registered via `ShuffleDependency` constructor (line 252)

**Stage Cleanup Process:**
When jobs complete, `cleanupStateForJobAndIndependentStages()` removes stages no longer needed:
1. Identifies stages registered to the completed job
2. Removes job ID from each stage's `jobIds` set
3. If a stage has no remaining jobs, removes it from:
   - `stageIdToStage`
   - `shuffleIdToMapStage`
   - `runningStages`, `waitingStages`, `failedStages`
4. Clears cache locations to release memory

**Memory Leak Prevention:**
Critical design principles (DAGScheduler.scala lines 118-122):
- All data structures cleared when jobs end
- New data structures must be added to `DAGSchedulerSuite.assertDataStructuresEmpty`
- ContextCleaner uses periodic GC to trigger weak reference cleanup
- Shuffle data cleaned asynchronously to prevent blocking

### Stage Creation and DAG Building

**getOrCreateShuffleMapStage:**
The entry point for stage creation (lines 471-493):
1. Checks if stage exists in `shuffleIdToMapStage`
2. If not, calls `getMissingAncestorShuffleDependencies()` to find all missing parent stages
3. Creates parent stages first via `createShuffleMapStage()`
4. Finally creates the requested stage
5. Handles concurrent creation (SPARK-13902) by rechecking before creation

**createShuffleMapStage:**
Creates new ShuffleMapStage objects (lines 517-546):
1. Gets shuffle dependencies and resource profiles from RDD
2. Validates barrier stages (dynamic allocation, slots, RDD chain pattern)
3. Calls `getOrCreateParentStages()` to get/create parent stages
4. Allocates new stage ID via `nextStageId.getAndIncrement()`
5. Constructs ShuffleMapStage object
6. Registers in `stageIdToStage` and `shuffleIdToMapStage`
7. Updates job-stage mappings via `updateJobIdStageIdMaps()`
8. Registers shuffle with MapOutputTracker if not already present

**getOrCreateParentStages:**
Builds the stage DAG recursively (lines 671-676):
- Maps each shuffle dependency to its ShuffleMapStage
- Calls `getOrCreateShuffleMapStage()` for each dependency
- Returns list of parent stages

### Critical Lifecycle Phases

**Phase 1: Creation**
Stage objects created once per shuffle/result operation, reused across attempts.

**Phase 2: Submission**
`submitMissingTasks()` prepares stage for execution:
- For indeterminate stages with prior attempts, cleans shuffle outputs and calls `newShuffleMergeState()`
- Creates new StageInfo via `makeNewStageAttempt()`
- Determines missing partitions
- Submits TaskSet to TaskScheduler

**Phase 3: Execution**
Tasks run and report results. MapOutputTracker records shuffle outputs. Merge results tracked via `shuffleMergeId`.

**Phase 4: Completion/Failure**
On success: marks stage complete, submits child stages
On failure: handles fetch failures, may trigger rollback of indeterminate stages

**Phase 5: Cleanup**
When all jobs depending on stage complete, stage removed from tracking maps and eligible for GC.

---

## Detailed Technical Analysis

### 1. Stage Object Structure and Initialization

#### Base Stage Class
The abstract `Stage` class (Stage.scala lines 56-172) defines the core structure:

```scala
private[scheduler] abstract class Stage(
    val id: Int,
    val rdd: RDD[_],
    val numTasks: Int,
    val parents: List[Stage],
    val firstJobId: Int,
    val callSite: CallSite,
    val resourceProfileId: Int)
```

**Key Fields:**
- `id`: Unique stage identifier, allocated sequentially via `DAGScheduler.nextStageId`
- `rdd`: The RDD this stage computes
- `numTasks`: Number of tasks (typically equals number of partitions)
- `parents`: List of parent stages (dependencies)
- `firstJobId`: ID of the first job that created this stage (for FIFO scheduling)
- `jobIds`: HashSet of all jobs that depend on this stage

**Attempt Tracking:**
```scala
// Stage.scala lines 72-85
private var nextAttemptId: Int = 0
private[scheduler] var isChecksumMismatched: Boolean = false
private[scheduler] var maxChecksumMismatchedId: Int = nextAttemptId
private[scheduler] var maxAttemptIdToIgnore: Option[Int] = None
val failedAttemptIds = new HashSet[Int]
```

The `nextAttemptId` counter increments each time `makeNewStageAttempt()` is called. Failed attempts are recorded in `failedAttemptIds` to limit retries (configurable via `spark.stage.maxConsecutiveAttempts`).

**StageInfo Management:**
```scala
// Stage.scala lines 104-105, 127-137
private var _latestInfo: StageInfo =
  StageInfo.fromStage(this, nextAttemptId, resourceProfileId = resourceProfileId)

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

Each attempt creates a new StageInfo object for listeners/UI, but the Stage object itself persists.

#### ShuffleMapStage Specialization
ShuffleMapStage (ShuffleMapStage.scala lines 37-97) adds shuffle-specific functionality:

```scala
private[spark] class ShuffleMapStage(
    id: Int,
    rdd: RDD[_],
    numTasks: Int,
    parents: List[Stage],
    firstJobId: Int,
    callSite: CallSite,
    val shuffleDep: ShuffleDependency[_, _, _],
    mapOutputTrackerMaster: MapOutputTrackerMaster,
    resourceProfileId: Int)
```

**Key Fields:**
- `shuffleDep`: The shuffle dependency this stage produces
- `pendingPartitions`: HashSet of partitions needing computation
- `_mapStageJobs`: List of ActiveJobs submitted directly for this map stage

**Availability Check:**
```scala
// ShuffleMapStage.scala lines 84-89
def numAvailableOutputs: Int =
  mapOutputTrackerMaster.getNumAvailableOutputs(shuffleDep.shuffleId)

def isAvailable: Boolean = numAvailableOutputs == numPartitions
```

A stage is "available" when all partitions have registered outputs in MapOutputTracker.

**Missing Partitions:**
```scala
// ShuffleMapStage.scala lines 92-96
override def findMissingPartitions(): Seq[Int] = {
  mapOutputTrackerMaster
    .findMissingPartitions(shuffleDep.shuffleId)
    .getOrElse(0 until numPartitions)
}
```

### 2. Stage Creation and DAG Building

#### Entry Points for Stage Creation

**For Job Submission:**
When a job is submitted via `DAGScheduler.handleJobSubmitted()`:
```scala
// DAGScheduler.scala line 1350
finalStage = createResultStage(finalRDD, func, partitions, jobId, callSite)
```

**For Shuffle Dependencies:**
When building parent stages:
```scala
// DAGScheduler.scala lines 471-493
private def getOrCreateShuffleMapStage(
    shuffleDep: ShuffleDependency[_, _, _],
    firstJobId: Int): ShuffleMapStage = {
  shuffleIdToMapStage.get(shuffleDep.shuffleId) match {
    case Some(stage) =>
      stage
    case None =>
      // Create stages for all missing ancestor shuffle dependencies
      getMissingAncestorShuffleDependencies(shuffleDep.rdd).foreach { dep =>
        if (!shuffleIdToMapStage.contains(dep.shuffleId)) {
          createShuffleMapStage(dep, firstJobId)
        }
      }
      // Finally, create a stage for the given shuffle dependency
      createShuffleMapStage(shuffleDep, firstJobId)
  }
}
```

**Key Design Decision:**
The check `if (!shuffleIdToMapStage.contains(dep.shuffleId))` prevents duplicate stage creation. This handles the race condition where multiple parent dependencies might trigger creation of the same ancestor stage (SPARK-13902).

#### Stage DAG Construction Algorithm

**Step 1: Find Missing Ancestors**
```scala
// DAGScheduler.scala lines 679-701
private def getMissingAncestorShuffleDependencies(
    rdd: RDD[_]): ListBuffer[ShuffleDependency[_, _, _]] = {
  val ancestors = new ListBuffer[ShuffleDependency[_, _, _]]
  val visited = new HashSet[RDD[_]]
  val waitingForVisit = new ListBuffer[RDD[_]]
  waitingForVisit += rdd
  while (waitingForVisit.nonEmpty) {
    val toVisit = waitingForVisit.remove(0)
    if (!visited(toVisit)) {
      visited += toVisit
      val (shuffleDeps, _) = getShuffleDependenciesAndResourceProfiles(toVisit)
      // Add missing shuffle dependencies
      shuffleDeps.foreach { shuffleDep =>
        if (!shuffleIdToMapStage.contains(shuffleDep.shuffleId)) {
          ancestors.prepend(shuffleDep)
          waitingForVisit += shuffleDep.rdd
        }
      }
      // Handle narrow dependencies
      // ...
    }
  }
  ancestors
}
```

This performs a breadth-first traversal of the RDD DAG, collecting shuffle dependencies not yet registered.

**Step 2: Create Stages Bottom-Up**
```scala
// DAGScheduler.scala lines 671-676
private def getOrCreateParentStages(
    shuffleDeps: HashSet[ShuffleDependency[_, _, _]],
    firstJobId: Int): List[Stage] = {
  shuffleDeps.map { shuffleDep =>
    getOrCreateShuffleMapStage(shuffleDep, firstJobId)
  }.toList
}
```

The recursive nature of `getOrCreateShuffleMapStage()` ensures parents are created before children.

**Step 3: Stage Registration**
```scala
// DAGScheduler.scala lines 532-534
stageIdToStage(id) = stage
shuffleIdToMapStage(shuffleDep.shuffleId) = stage
updateJobIdStageIdMaps(jobId, stage)
```

**Step 4: Shuffle Registration**
```scala
// DAGScheduler.scala lines 536-544
if (!mapOutputTracker.containsShuffle(shuffleDep.shuffleId)) {
  logInfo(log"Registering RDD ${MDC(RDD_ID, rdd.id)} as input to " +
    log"shuffle ${MDC(SHUFFLE_ID, shuffleDep.shuffleId)}")
  mapOutputTracker.registerShuffle(shuffleDep.shuffleId, rdd.partitions.length,
    shuffleDep.partitioner.numPartitions)
}
```

This registers the shuffle with MapOutputTracker to track map outputs.

#### Job-Stage Relationship Management

**updateJobIdStageIdMaps:**
```scala
// DAGScheduler.scala lines 846-858
private def updateJobIdStageIdMaps(jobId: Int, stage: Stage): Unit = {
  @tailrec
  def updateJobIdStageIdMapsList(stages: List[Stage]): Unit = {
    if (stages.nonEmpty) {
      val s = stages.head
      s.jobIds += jobId
      jobIdToStageIds.getOrElseUpdate(jobId, new HashSet[Int]()) += s.id
      val parentsWithoutThisJobId = s.parents.filter { !_.jobIds.contains(jobId) }
      updateJobIdStageIdMapsList(parentsWithoutThisJobId ++ stages.tail)
    }
  }
  updateJobIdStageIdMapsList(List(stage))
}
```

This tail-recursive function:
1. Adds jobId to each stage's `jobIds` set
2. Adds stage ID to `jobIdToStageIds[jobId]`
3. Recursively processes parent stages not yet associated with this job

### 3. Indeterminate Stages and Shuffle Merge State

#### Determinism Levels

**DeterministicLevel Enum:**
```scala
// RDD.scala lines 2205-2207
@DeveloperApi
object DeterministicLevel extends Enumeration {
  val DETERMINATE, UNORDERED, INDETERMINATE = Value
}
```

- **DETERMINATE**: RDD always produces the same output
- **UNORDERED**: Output elements are the same but order may vary
- **INDETERMINATE**: Output may differ between executions (e.g., sampling)

**Stage Indeterminacy Checks:**
```scala
// Stage.scala lines 159-171
def isIndeterminate: Boolean = {
  rdd.outputDeterministicLevel == DeterministicLevel.INDETERMINATE
}

def isParentIndeterminate: Boolean = {
  parents.exists(_.isStageIndeterminate)
}

def isStageIndeterminate: Boolean = {
  !rdd.isReliablyCheckpointed && isChecksumMismatched
}
```

A stage becomes "stage indeterminate" when:
1. It's not reliably checkpointed (checkpointed data is deterministic)
2. Checksum mismatches have been detected across attempts

#### Checksum Mismatch Detection

When task checksums differ:
```scala
// Stage.scala lines 76-93
private[scheduler] var isChecksumMismatched: Boolean = false
private[scheduler] var maxChecksumMismatchedId: Int = nextAttemptId
private[scheduler] var maxAttemptIdToIgnore: Option[Int] = None
```

The `maxAttemptIdToIgnore` prevents accepting results from old attempts that may have consumed inconsistent data.

#### Shuffle Merge State Management

**ShuffleDependency State:**
```scala
// Dependency.scala lines 147-165
private[spark] var mergerLocs: Seq[BlockManagerId] = Nil
private[this] var _shuffleMergeFinalized: Boolean = false
private[this] var _shuffleMergeId: Int = 0

def shuffleMergeId: Int = _shuffleMergeId
```

**Reset on Indeterminate Stage Retry:**
```scala
// Dependency.scala lines 194-200
def newShuffleMergeState(): Unit = {
  _shuffleMergeFinalized = false
  mergerLocs = Nil
  _shuffleMergeId += 1
  finalizeTask = None
  shufflePushCompleted.clear()
}
```

**Invocation During Stage Submission:**
```scala
// DAGScheduler.scala lines 1561-1586
stage match {
  case sms: ShuffleMapStage if !sms.isAvailable =>
    if (!sms.shuffleDep.checksumMismatchFullRetryEnabled && stage.isIndeterminate) {
      if (sms.getNextAttemptId > 0) {
        // Validate rollback of succeeding stages
        val stagesToRollback = collectSucceedingStages(sms)
        filterAndAbortUnrollbackableStages(stagesToRollback)
        // ...
        val numActiveJobsWithStageAfterRollback =
          activeJobs.count(job => stagesToRollback.contains(job.finalStage))
        if (numActiveJobsWithStageAfterRollback == 0) {
          // All jobs aborted, no need to continue
          return
        }
      }
      mapOutputTracker.unregisterAllMapAndMergeOutput(sms.shuffleDep.shuffleId)
      sms.shuffleDep.newShuffleMergeState()
    }
  case _ =>
}
```

This ensures:
1. Old shuffle outputs are cleared
2. Merge state is reset with new `shuffleMergeId`
3. Succeeding stages are rolled back to avoid inconsistent data

#### Rollback of Succeeding Stages

**collectSucceedingStages:**
Finds all stages that consume outputs from a given stage.

**filterAndAbortUnrollbackableStages:**
Result stages cannot be rolled back (results may have been delivered to user). These must be aborted, failing their jobs.

**Shuffle Merge Finalization:**
```scala
// DAGScheduler.scala lines 2802-2833
private[scheduler] def handleShuffleMergeFinalized(
    stage: ShuffleMapStage, shuffleMergeId: Int): Unit = {
  // Check if update is for the same merge id
  if (stage.shuffleDep.shuffleMergeId == shuffleMergeId) {
    stage.shuffleDep.markShuffleMergeFinalized()
    if (stage.pendingPartitions.isEmpty)
      if (runningStages.contains(stage)) {
        processShuffleMapStageCompletion(stage)
      } else if (stage.isIndeterminate) {
        // For cancelled indeterminate stages, unregister merge results
        mapOutputTracker.unregisterAllMergeResult(stage.shuffleDep.shuffleId)
      }
  }
}
```

The `shuffleMergeId` check prevents dangling tasks from a previous attempt from finalizing the current attempt's merge.

### 4. Stage Attempts and Retry Mechanism

#### Attempt Management

**Creating New Attempts:**
```scala
// Stage.scala lines 127-137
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

**Important:** The same Stage object is reused. Only StageInfo (metadata for listeners/UI) is recreated.

**Failure Tracking:**
```scala
// DAGScheduler.scala lines 2235-2240
if (!ignoreStageFailure) {
  failedStage.failedAttemptIds.add(task.stageAttemptId)
}

val shouldAbortStage =
  failedStage.failedAttemptIds.size >= maxConsecutiveStageAttempts ||
  disallowStageRetryForTest
```

Stages are aborted after `spark.stage.maxConsecutiveAttempts` (default 4) failures.

#### Stage Resubmission

**Failure Detection:**
Failures detected via:
1. FetchFailed events (shuffle output unavailable)
2. Executor loss events
3. Task failures
4. Checksum mismatches

**Resubmission Trigger:**
```scala
// DAGScheduler.scala lines 1184-1196
private[scheduler] def resubmitFailedStages(): Unit = {
  if (failedStages.nonEmpty) {
    logInfo("Resubmitting failed stages")
    clearCacheLocs()
    val failedStagesCopy = failedStages.toArray
    failedStages.clear()
    for (stage <- failedStagesCopy.sortBy(_.firstJobId)) {
      submitStage(stage)
    }
  }
}
```

Called after a delay (configurable via `spark.scheduler.resubmit.waitTime`) to allow multiple failures to be detected before resubmission.

**submitStage Logic:**
```scala
// Checks if stage is already running, waiting, or failed
// Checks if parent stages are available
// If parents missing, submits parents and adds stage to waiting
// Otherwise, calls submitMissingTasks()
```

#### Task Completion from Old Attempts

**Handling Zombie Tasks:**
```scala
// DAGScheduler.scala lines 2217-2223
if (failedStage.latestInfo.attemptNumber() != task.stageAttemptId) {
  logInfo(log"Ignoring fetch failure from ${MDC(TASK_ID, task)} as it's from " +
    log"${MDC(FAILED_STAGE, failedStage)} attempt " +
    log"${MDC(STAGE_ATTEMPT_ID, task.stageAttemptId)} and there is a more recent attempt")
} else {
  // Handle the failure
}
```

Tasks from old attempts are ignored based on `stageAttemptId` mismatch.

**Determinate Stage Optimization:**
```scala
// DAGScheduler.scala lines 2089-2094
def stageWithChecksumMismatchFullRetryEnabled(stage: Stage): Boolean = {
  stage match {
    case s: ShuffleMapStage => s.shuffleDep.checksumMismatchFullRetryEnabled
    case _ => stage.parents.exists(stageWithChecksumMismatchFullRetryEnabled)
  }
}
```

For determinate stages (or when checksum full retry is enabled), successful task completions from old attempts can still count. This optimizes resource usage by not rerunning tasks that already succeeded.

### 5. Cache Visibility Tracking

#### Cache Location Management

**Cache Location Map:**
```scala
// DAGScheduler.scala lines 187-190
private val cacheLocs = new HashMap[Int, IndexedSeq[Seq[TaskLocation]]]
```

Synchronized map tracking cached partition locations for each RDD.

**Getting Cache Locations:**
```scala
// DAGScheduler.scala lines 442-460
private[scheduler]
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

**Cache Invalidation:**
```scala
// DAGScheduler.scala lines 462-464
private def clearCacheLocs(): Unit = cacheLocs.synchronized {
  cacheLocs.clear()
}
```

Called when:
- Resubmitting failed stages (line 1189)
- Ensuring consistent cache state after failures

#### Visibility Tracking Feature

**Configuration:**
```scala
// DAGScheduler.scala line 332
private val trackingCacheVisibility: Boolean =
  sc.conf.get(RDD_CACHE_VISIBILITY_TRACKING_ENABLED)
```

**Update on Task Completion:**
```scala
// DAGScheduler.scala lines 2075-2079
if (trackingCacheVisibility) {
  // Update rdd blocks' visibility status
  blockManagerMaster.updateRDDBlockVisibility(
    event.taskInfo.taskId, visible = event.reason == Success)
}
```

**Purpose:**
Tracks which cached RDD blocks are "visible" (successfully computed and available). This helps:
1. Determine if cached data is still valid after failures
2. Decide whether to recompute or fetch from cache
3. Optimize task scheduling based on cache availability

#### Impact on Stage Recomputation

**Scenario 1: Cache Available**
If partition is cached and visible, task can read from cache instead of recomputing.

**Scenario 2: Cache Lost (Executor Failure)**
If executor hosting cache dies:
1. Cache locations become stale
2. `clearCacheLocs()` called on resubmission
3. Tasks must recompute or fetch shuffle outputs

**Scenario 3: Indeterminate Stage with Cache**
Cached results from indeterminate RDD may be inconsistent across attempts. Spark must:
1. Invalidate caches when recomputing indeterminate stages
2. Ensure downstream stages don't mix cached and recomputed data

### 6. Fetch Failures and Stage Rollback

#### Fetch Failure Handling

**FetchFailed Event:**
```scala
// DAGScheduler.scala lines 2213-2282
case FetchFailed(bmAddress, shuffleId, _, mapIndex, reduceId, failureMessage) =>
  val failedStage = stageIdToStage(task.stageId)
  val mapStage = shuffleIdToMapStage(shuffleId)

  // Ignore if from old attempt
  if (failedStage.latestInfo.attemptNumber() != task.stageAttemptId) {
    // Ignore
  } else {
    // Mark stage as failed
    failedStage.failedAttemptIds.add(task.stageAttemptId)

    // Unregister map outputs
    if (mapStage.rdd.isBarrier()) {
      mapOutputTracker.unregisterAllMapAndMergeOutput(shuffleId)
    } else if (mapIndex != -1) {
      mapOutputTracker.unregisterMapOutput(shuffleId, mapIndex, bmAddress)
      // Possibly unregister merge result
    }

    // Handle indeterminate stages
    if (mapStage.isIndeterminate && !mapStage.isAvailable) {
      // May need to rollback succeeding stages
    }
  }
```

**Key Steps:**
1. Identify failed stage and map stage producing shuffle
2. Verify failure is from current attempt
3. Unregister lost map outputs
4. For indeterminate stages, rollback succeeding stages

#### Indeterminate Stage Rollback

**Rollback Logic:**
```scala
// DAGScheduler.scala lines 1906-1937
private[scheduler] def rollbackSucceedingStages(mapStage: ShuffleMapStage): Unit = {
  val stagesToRollback = collectSucceedingStages(mapStage).filterNot(_ == mapStage)
  val stagesCanRollback = filterAndAbortUnrollbackableStages(stagesToRollback)

  // Abort jobs if no active jobs remain
  val numActiveJobsWithStageAfterRollback =
    activeJobs.count(job => stagesCanRollback.contains(job.finalStage))
  if (numActiveJobsWithStageAfterRollback == 0) {
    return
  }

  // Mark stages for rollback
  stagesCanRollback.foreach { rollbackStage =>
    rollbackStage.markAsRollingBack()
  }

  // Handle ShuffleMapStages
  stagesCanRollback.foreach {
    case rollbackMapStage: ShuffleMapStage =>
      // Clear shuffle outputs and merge state
      mapOutputTracker.unregisterAllMapAndMergeOutput(
        rollbackMapStage.shuffleDep.shuffleId)
      rollbackMapStage.shuffleDep.newShuffleMergeState()
    case _ =>
  }

  // Resubmit stages
  resubmitFailedStages()
}
```

**Why Rollback?**
Indeterminate stages may produce different outputs on retry. Succeeding stages that consumed old outputs must be re-executed to ensure consistency.

**Unrollbackable Stages:**
Result stages that have completed tasks cannot be rolled back (user may have received partial results). These stages cause job abortion.

#### Stage Marking and Cleanup

**markAsRollingBack:**
```scala
// Stage.scala lines 119-125
private[scheduler] def markAsRollingBack(): Unit = {
  // Only if the stage has been submitted
  if (getNextAttemptId > 0) {
    maxAttemptIdToIgnore = Some(latestInfo.attemptNumber())
  }
}
```

Sets `maxAttemptIdToIgnore` to prevent accepting results from the current (now invalid) attempt.

### 7. Cleanup and Memory Management

#### Stage Cleanup Trigger

**When Jobs Complete:**
```scala
// DAGScheduler.scala lines 866-913
private def cleanupStateForJobAndIndependentStages(job: ActiveJob): Unit = {
  val registeredStages = jobIdToStageIds.get(job.jobId)
  if (registeredStages.isEmpty || registeredStages.get.isEmpty) {
    logError(log"No stages registered for job ${MDC(JOB_ID, job.jobId)}")
  } else {
    stageIdToStage.filter {
      case (stageId, _) => registeredStages.get.contains(stageId)
    }.foreach {
      case (stageId, stage) =>
        val jobSet = stage.jobIds
        if (!jobSet.contains(job.jobId)) {
          logError(log"Job ${MDC(JOB_ID, job.jobId)} not registered for stage")
        } else {
          def removeStage(stageId: Int): Unit = {
            // Remove from running/waiting/failed sets
            for (stage <- stageIdToStage.get(stageId)) {
              if (runningStages.contains(stage)) runningStages -= stage
              if (waitingStages.contains(stage)) waitingStages -= stage
              if (failedStages.contains(stage)) failedStages -= stage
            }
            // Remove from shuffleIdToMapStage
            for ((k, v) <- shuffleIdToMapStage.find(_._2 == stage)) {
              shuffleIdToMapStage.remove(k)
            }
            // Remove from stageIdToStage
            stageIdToStage -= stageId
            logDebug("After removal of stage %d, remaining stages = %d"
              .format(stageId, stageIdToStage.size))
          }

          jobSet -= job.jobId
          if (jobSet.isEmpty && !stage.isShufflePushMergesInProgress) {
            // No other jobs need this stage
            removeStage(stageId)
          }
        }
    }
  }
  jobIdToStageIds -= job.jobId
}
```

**Cleanup Steps:**
1. Get all stages registered to the job
2. For each stage, remove job ID from stage's `jobIds` set
3. If stage has no remaining jobs AND no shuffle merges in progress, remove stage from:
   - `stageIdToStage`
   - `shuffleIdToMapStage`
   - `runningStages`, `waitingStages`, `failedStages`
4. Remove job from `jobIdToStageIds`

#### ContextCleaner Integration

**Weak Reference Registration:**
```scala
// Dependency.scala line 252
_rdd.sparkContext.cleaner.foreach(_.registerShuffleForCleanup(this))
```

When ShuffleDependency is created, it registers with ContextCleaner.

**ContextCleaner Structure:**
```scala
// ContextCleaner.scala lines 65-84
private[spark] class ContextCleaner(
    sc: SparkContext,
    shuffleDriverComponents: ShuffleDriverComponents) extends Logging {

  private val referenceBuffer =
    Collections.newSetFromMap[CleanupTaskWeakReference](new ConcurrentHashMap)

  private val referenceQueue = new ReferenceQueue[AnyRef]

  private val cleaningThread = new Thread() { override def run(): Unit = keepCleaning() }

  private val periodicGCService: ScheduledExecutorService =
    ThreadUtils.newDaemonSingleThreadScheduledExecutor("context-cleaner-periodic-gc")
}
```

**Cleanup Loop:**
```scala
// ContextCleaner.scala lines 189-220
private def keepCleaning(): Unit = Utils.tryOrStopSparkContext(sc) {
  while (!stopped) {
    try {
      val reference = Option(referenceQueue.remove(ContextCleaner.REF_QUEUE_POLL_TIMEOUT))
        .map(_.asInstanceOf[CleanupTaskWeakReference])
      synchronized {
        reference.foreach { ref =>
          referenceBuffer.remove(ref)
          ref.task match {
            case CleanRDD(rddId) =>
              doCleanupRDD(rddId, blocking = blockOnCleanupTasks)
            case CleanShuffle(shuffleId) =>
              doCleanupShuffle(shuffleId, blocking = blockOnShuffleCleanupTasks)
            case CleanBroadcast(broadcastId) =>
              doCleanupBroadcast(broadcastId, blocking = blockOnCleanupTasks)
            // ...
          }
        }
      }
    } catch {
      case ie: InterruptedException if stopped => // ignore
      case e: Exception => logError("Error in cleaning thread", e)
    }
  }
}
```

**Shuffle Cleanup:**
```scala
// ContextCleaner.scala lines 235-251
def doCleanupShuffle(shuffleId: Int, blocking: Boolean): Unit = {
  try {
    if (mapOutputTrackerMaster.containsShuffle(shuffleId)) {
      logDebug("Cleaning shuffle " + shuffleId)
      // Shuffle must be removed before unregistering from output tracker
      shuffleDriverComponents.removeShuffle(shuffleId, blocking)
      mapOutputTrackerMaster.unregisterShuffle(shuffleId)
      listeners.asScala.foreach(_.shuffleCleaned(shuffleId))
      logDebug("Cleaned shuffle " + shuffleId)
    } else {
      logDebug("Asked to cleanup non-existent shuffle")
    }
  } catch {
    case e: Exception => logError(log"Error cleaning shuffle", e)
  }
}
```

**Periodic GC:**
```scala
// ContextCleaner.scala lines 132-133
periodicGCService.scheduleAtFixedRate(() => System.gc(),
  periodicGCInterval, periodicGCInterval, TimeUnit.SECONDS)
```

Triggers GC periodically (configurable via `spark.cleaner.periodicGC.interval`) to ensure weak references are collected in long-running applications with low memory pressure.

#### Memory Leak Prevention

**Design Principles (DAGScheduler.scala lines 103-122):**
1. **Cleanup on Job Completion:** All data structures cleared when jobs end
2. **Test Coverage:** `DAGSchedulerSuite.assertDataStructuresEmpty` checks for leaks
3. **Weak References:** ContextCleaner uses weak references for automatic cleanup
4. **Periodic GC:** Forces GC in low-pressure scenarios
5. **Asynchronous Cleanup:** Shuffle cleanup doesn't block critical paths

**Data Structures to Clean:**
- `stageIdToStage`: Stages no longer needed
- `shuffleIdToMapStage`: Shuffle-to-stage mappings
- `jobIdToStageIds`: Job-to-stage mappings
- `cacheLocs`: RDD cache location maps
- MapOutputTracker: Shuffle output locations
- BlockManager: Cached RDD blocks

### 8. Complete Lifecycle Diagram

```mermaid
stateDiagram-v2
    [*] --> Created: Job Submitted

    Created --> Registered: Stage Created & Registered
    note right of Created
        - Allocate Stage ID
        - Create Stage object
        - Register in stageIdToStage
        - Register in shuffleIdToMapStage
        - Update jobIdToStageIdMaps
    end note

    Registered --> Waiting: Parent Stages Not Ready
    Registered --> Submitted: Parent Stages Ready

    Waiting --> Submitted: Parents Complete

    Submitted --> Running: TaskSet Submitted
    note right of Submitted
        - makeNewStageAttempt() creates StageInfo
        - Find missing partitions
        - For indeterminate stages:
          * Clear shuffle outputs
          * Call newShuffleMergeState()
        - Submit TaskSet to TaskScheduler
    end note

    Running --> Completed: All Tasks Succeed
    Running --> Failed: Tasks Fail / Fetch Failure
    Running --> Running: Task Retry

    Failed --> Submitted: Retry (if attempts < max)
    Failed --> Aborted: Max Attempts Reached

    Completed --> ChildSubmitted: Submit Child Stages
    Completed --> JobComplete: All Stages Done

    Aborted --> JobFailed: Abort Dependent Jobs

    JobComplete --> Cleanup: cleanupStateForJobAndIndependentStages()
    JobFailed --> Cleanup

    Cleanup --> [*]: Stage Removed & GC Eligible
    note right of Cleanup
        - Remove from stageIdToStage
        - Remove from shuffleIdToMapStage
        - Remove from job tracking maps
        - Clear cache locations
        - ContextCleaner eventually cleans shuffle data
    end note
```

### 9. Stage Attempt Lifecycle

```mermaid
sequenceDiagram
    participant JS as Job Submission
    participant DS as DAGScheduler
    participant S as Stage Object
    participant SI as StageInfo
    participant TS as TaskScheduler
    participant MOT as MapOutputTracker

    JS->>DS: submitJob()
    DS->>DS: getOrCreateShuffleMapStage()
    DS->>S: new Stage(id, rdd, parents, ...)
    Note over S: nextAttemptId = 0<br/>_latestInfo = StageInfo(attemptId=0)
    DS->>DS: Register in stageIdToStage, shuffleIdToMapStage
    DS->>MOT: registerShuffle()

    DS->>S: makeNewStageAttempt()
    S->>SI: new StageInfo(attemptId=0)
    S->>S: nextAttemptId = 1
    DS->>TS: submitTasks(TaskSet)

    Note over TS: Tasks Execute

    alt Task Failure
        TS->>DS: handleTaskCompletion(FetchFailed)
        DS->>S: failedAttemptIds.add(0)
        alt Retry Allowed
            DS->>S: makeNewStageAttempt()
            S->>SI: new StageInfo(attemptId=1)
            S->>S: nextAttemptId = 2
            alt Indeterminate Stage
                DS->>MOT: unregisterAllMapAndMergeOutput()
                DS->>S: shuffleDep.newShuffleMergeState()
                Note over S: shuffleMergeId++
            end
            DS->>TS: submitTasks(TaskSet)
        else Max Retries Exceeded
            DS->>DS: abortStage()
        end
    else All Tasks Succeed
        DS->>MOT: Register map outputs
        DS->>DS: processShuffleMapStageCompletion()
        DS->>DS: submitWaitingChildStages()
    end

    Note over DS,S: Stage object persists<br/>across all attempts
```

### 10. Indeterminate Stage Handling

```mermaid
flowchart TD
    A[Stage Needs Resubmission] --> B{Is Stage Indeterminate?}
    B -->|No| C[Normal Retry]
    B -->|Yes| D[getNextAttemptId > 0?]

    D -->|No| C
    D -->|Yes| E[collectSucceedingStages]

    E --> F[filterAndAbortUnrollbackableStages]

    F --> G{Any Result Stages<br/>with completed tasks?}
    G -->|Yes| H[Abort those jobs]
    G -->|No| I[Continue]

    H --> J{Any active jobs<br/>remain?}
    J -->|No| K[Return - no work to do]
    J -->|Yes| I

    I --> L[Mark stages for rollback:<br/>maxAttemptIdToIgnore = current attempt]

    L --> M[For each ShuffleMapStage to rollback]
    M --> N[unregisterAllMapAndMergeOutput]
    N --> O[newShuffleMergeState<br/>shuffleMergeId++]

    O --> P[Clear merge state:<br/>- mergerLocs = Nil<br/>- finalizeTask = None<br/>- shufflePushCompleted.clear]

    P --> Q[Resubmit stages]
    Q --> R[New attempt with clean state]

    style B fill:#f9f,stroke:#333
    style G fill:#f96,stroke:#333
    style O fill:#6f9,stroke:#333
```

---

## Code References

### Core Stage Classes
- `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/scheduler/Stage.scala`
  - Lines 56-172: Base Stage class definition
  - Lines 72-93: Attempt tracking fields
  - Lines 127-137: makeNewStageAttempt method
  - Lines 159-171: Indeterminacy checks

- `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/scheduler/ShuffleMapStage.scala`
  - Lines 37-97: ShuffleMapStage class
  - Lines 60: pendingPartitions field
  - Lines 84-89: Availability checks
  - Lines 92-96: findMissingPartitions method

- `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/scheduler/ResultStage.scala`
  - Lines 30-68: ResultStage class

- `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/scheduler/StageInfo.scala`
  - Lines 31-86: StageInfo class for attempt metadata
  - Lines 88-125: StageInfo companion object

### DAGScheduler Stage Management
- `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala`
  - Lines 152-160: Core tracking maps (stageIdToStage, shuffleIdToMapStage, jobIdToStageIds)
  - Lines 471-493: getOrCreateShuffleMapStage method
  - Lines 517-546: createShuffleMapStage method
  - Lines 647-665: createResultStage method
  - Lines 671-676: getOrCreateParentStages method
  - Lines 679-701: getMissingAncestorShuffleDependencies method
  - Lines 846-858: updateJobIdStageIdMaps method

### Cleanup and Memory Management
- `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala`
  - Lines 103-122: Memory leak prevention guidelines
  - Lines 866-913: cleanupStateForJobAndIndependentStages method
  - Lines 3102-3142: abortStage method

- `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/ContextCleaner.scala`
  - Lines 65-150: ContextCleaner class structure
  - Lines 152-186: Registration methods (registerRDDForCleanup, registerShuffleForCleanup, etc.)
  - Lines 189-220: keepCleaning main loop
  - Lines 235-251: doCleanupShuffle method

### Indeterminate Stage Handling
- `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/Dependency.scala`
  - Lines 163-165: shuffleMergeId field
  - Lines 194-200: newShuffleMergeState method

- `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala`
  - Lines 1561-1586: Indeterminate stage handling in submitMissingTasks
  - Lines 1906-1937: rollbackSucceedingStages method
  - Lines 2802-2833: handleShuffleMergeFinalized method
  - Lines 2835-2852: handleShufflePushCompleted method

### Cache Visibility Tracking
- `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala`
  - Lines 42: RDD_CACHE_VISIBILITY_TRACKING_ENABLED import
  - Lines 190: cacheLocs map declaration
  - Lines 332: trackingCacheVisibility flag
  - Lines 442-460: getCacheLocs method
  - Lines 462-464: clearCacheLocs method
  - Lines 2075-2079: Cache visibility update on task completion

### Fetch Failure and Retry
- `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala`
  - Lines 1184-1196: resubmitFailedStages method
  - Lines 2028-2400: handleTaskCompletion method (includes FetchFailed handling)
  - Lines 2213-2282: FetchFailed case handling

### MapOutputTracker
- `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/MapOutputTracker.scala`
  - Lines 836-846: registerShuffle method
  - Lines 878-884: unregisterAllMapAndMergeOutput method
  - Lines 896-901: registerShufflePushMergerLocations method

### Determinism
- `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/rdd/RDD.scala`
  - Lines 2205-2207: DeterministicLevel enumeration

---

## Conclusion

The Stage lifecycle in Apache Spark is a sophisticated system designed for:

1. **Efficient DAG Execution**: Stages are created once and reused across attempts, minimizing object allocation
2. **Fault Tolerance**: Failed stages are retried with proper tracking of attempt IDs and failure counts
3. **Indeterminacy Handling**: Special care for stages that may produce different outputs, with rollback mechanisms to ensure consistency
4. **Memory Management**: Comprehensive cleanup when jobs complete and weak reference-based garbage collection
5. **Cache Optimization**: Tracking of cached RDD locations to optimize task placement and avoid redundant computation

The interplay between Stage objects, StageInfo metadata, DAGScheduler tracking maps, and ContextCleaner creates a robust system that handles both normal execution and complex failure scenarios while preventing memory leaks in long-running applications.
