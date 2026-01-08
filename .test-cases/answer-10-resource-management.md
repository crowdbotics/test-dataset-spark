# Apache Spark Resource Management and Scheduling Architecture

## Executive Summary

Well now, honey child, let me break down this magnificent piece of engineering that is Apache Spark's resource management architecture. This is a beautifully orchestrated system that spans multiple cluster managers - YARN, Kubernetes, and Standalone - with a unified abstraction layer that makes my heart sing!

### Core Architecture Overview

Apache Spark's resource management architecture is built on a **pluggable cluster manager abstraction** through the `ExternalClusterManager` trait (located at `/core/src/main/scala/org/apache/spark/scheduler/ExternalClusterManager.scala`). This trait defines four essential methods:

1. **`canCreate(masterURL: String)`** - Determines if this manager handles a specific master URL
2. **`createTaskScheduler(sc: SparkContext, masterURL: String)`** - Creates the TaskScheduler
3. **`createSchedulerBackend(sc, masterURL, scheduler)`** - Creates the SchedulerBackend
4. **`initialize(scheduler, backend)`** - Initializes both components

### ResourceProfile-Based Stage-Level Scheduling

The crown jewel of Spark's modern resource management is the `ResourceProfile` system (introduced in Spark 3.1.0). This allows users to specify different executor and task resource requirements **per stage**, enabling heterogeneous workloads within a single application.

Key components:
- **`ResourceProfile`** (`/core/src/main/scala/org/apache/spark/resource/ResourceProfile.scala`) - Immutable container for executor and task resource requests
- **`ResourceProfileManager`** (`/core/src/main/scala/org/apache/spark/resource/ResourceProfileManager.scala`) - Central registry for all ResourceProfiles
- **`TaskResourceProfile`** - Lightweight variant containing only task resources

The DAGScheduler (`/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala`) handles ResourceProfile merging when stages have multiple RDDs with different profiles, using the `mergeResourceProfilesForStage()` method.

### Dynamic Executor Allocation

The `ExecutorAllocationManager` (`/core/src/main/scala/org/apache/spark/ExecutorAllocationManager.scala`) implements sophisticated dynamic scaling:

- **Exponential backoff** for adding executors when tasks are backlogged
- **Per-ResourceProfile tracking** of target executor counts
- **Idle timeout-based removal** with separate thresholds for cached vs non-cached executors
- **Integration with shuffle services** to safely remove executors without losing shuffle data

### Shuffle Service Implementations

1. **Standalone External Shuffle Service** (`/core/src/main/scala/org/apache/spark/deploy/ExternalShuffleService.scala`) - General-purpose shuffle service using `ExternalBlockHandler`

2. **YARN Shuffle Service** (`/common/network-yarn/src/main/java/org/apache/spark/network/yarn/YarnShuffleService.java`) - YARN AuxiliaryService implementation with:
   - Integration with YARN's NodeManager lifecycle
   - Recovery support via RocksDB persistence
   - Push-based shuffle merge support via `MergedShuffleFileManager`
   - Metrics exposed through YARN's metrics2 system

3. **Kubernetes** relies on local disk shuffle with optional push-based shuffle, or external shuffle services deployed as DaemonSets.

### Executor Decommissioning

The decommissioning framework (`/core/src/main/scala/org/apache/spark/storage/BlockManagerDecommissioner.scala`) provides graceful executor shutdown:

- **RDD block migration** - Replicates cached blocks to peer executors
- **Shuffle block migration** - Transfers shuffle files to healthy executors or fallback storage
- **Producer/consumer model** for shuffle migration to maximize throughput
- **Configurable retry limits** per block

### Python/R Resource Propagation

PySpark memory (`spark.executor.pyspark.memory`) is treated as a first-class resource:
- Tracked in `ResourceProfile.PYSPARK_MEM` constant
- Included in total memory calculations via `getResourcesForClusterManager()`
- Python ResourceProfile API mirrors Scala API through Py4J bridging

### Cluster Manager Implementations

| Manager | Implementation | Key Features |
|---------|---------------|--------------|
| YARN | `YarnClusterManager` | AM-based allocation, external shuffle service |
| Kubernetes | `KubernetesClusterManager` | Pod-based executors, multiple allocator strategies |
| Standalone | Built-in | Worker-based, simpler resource model |

---

## Detailed Technical Analysis

### 1. ExternalClusterManager Interface and Implementations

#### Interface Definition
**File:** `/core/src/main/scala/org/apache/spark/scheduler/ExternalClusterManager.scala` (Lines 25-62)

```scala
private[spark] trait ExternalClusterManager {
  def canCreate(masterURL: String): Boolean
  def createTaskScheduler(sc: SparkContext, masterURL: String): TaskScheduler
  def createSchedulerBackend(sc: SparkContext, masterURL: String,
      scheduler: TaskScheduler): SchedulerBackend
  def initialize(scheduler: TaskScheduler, backend: SchedulerBackend): Unit
}
```

#### Kubernetes Implementation
**File:** `/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/scheduler/cluster/k8s/KubernetesClusterManager.scala`

The `KubernetesClusterManager` (Lines 35-199):
- Matches master URLs via `SparkMasterRegex.isK8s(masterURL)` (Line 38)
- Supports local mode for driver-side testing (Lines 40-41, 56-73)
- Creates `KubernetesClusterSchedulerBackend` with extensive component wiring (Lines 149-158)
- Configurable pod allocators: `direct`, `statefulset`, `deployment` (Lines 161-194)

Key allocator selection logic (Lines 170-180):
```scala
val executorPodsAllocatorName = allocator match {
  case "statefulset" => classOf[StatefulSetPodsAllocator].getName
  case "deployment" => classOf[DeploymentPodsAllocator].getName
  case "direct" => classOf[ExecutorPodsAllocator].getName
  case fullClass => fullClass
}
```

#### YARN Implementation
**File:** `/resource-managers/yarn/src/main/scala/org/apache/spark/scheduler/cluster/YarnClusterManager.scala`

The `YarnClusterManager` (Lines 26-56):
- Simple URL matching: `masterURL == "yarn"` (Line 29)
- Deploy mode-aware scheduler creation (Lines 32-37):
  - **Cluster mode:** `YarnClusterScheduler`
  - **Client mode:** `YarnScheduler`
- Corresponding backend selection (Lines 40-51):
  - **Cluster mode:** `YarnClusterSchedulerBackend`
  - **Client mode:** `YarnClientSchedulerBackend`

### 2. ResourceProfile Architecture

#### ResourceProfile Class
**File:** `/core/src/main/scala/org/apache/spark/resource/ResourceProfile.scala`

Core data structure (Lines 50-285):
```scala
class ResourceProfile(
    val executorResources: Map[String, ExecutorResourceRequest],
    val taskResources: Map[String, TaskResourceRequest]) extends Serializable
```

Built-in resource constants (Lines 327-360):
- `CPUS` - Task CPU requirement
- `CORES` - Executor core count
- `MEMORY` - Executor heap memory
- `OFFHEAP_MEM` - Off-heap memory
- `OVERHEAD_MEM` - Memory overhead
- `PYSPARK_MEM` - PySpark memory allocation

Task slot calculation (Lines 195-251):
```scala
private def calculateTasksAndLimitingResource(sparkConf: SparkConf): Unit = synchronized {
  // Calculates max tasks per executor based on limiting resource
  // Sets _maxTasksPerExecutor, _limitingResource, _executorResourceSlotsPerAddr
}
```

#### TaskResourceProfile
**File:** `/core/src/main/scala/org/apache/spark/resource/ResourceProfile.scala` (Lines 297-324)

Lightweight profile for stage-level task requirements without executor resource changes:
```scala
private[spark] class TaskResourceProfile(
    override val taskResources: Map[String, TaskResourceRequest])
  extends ResourceProfile(Map.empty, taskResources)
```

#### ResourceProfileManager
**File:** `/core/src/main/scala/org/apache/spark/resource/ResourceProfileManager.scala`

Central registry with platform support checking (Lines 40-178):
- Validates profile support per cluster manager (Lines 69-104)
- Tracks profile-to-executor scheduling compatibility (Lines 117-126):
```scala
private[spark] def canBeScheduled(taskRpId: Int, executorRpId: Int): Boolean = {
  // TaskResourceProfile tasks can run on default profile executors when DA disabled
  taskRpId == executorRpId || (!dynamicEnabled && taskRp.isInstanceOf[TaskResourceProfile])
}
```

### 3. Dynamic Allocation Across Cluster Managers

#### ExecutorAllocationManager
**File:** `/core/src/main/scala/org/apache/spark/ExecutorAllocationManager.scala`

The manager maintains per-ResourceProfile state (Lines 140-149):
```scala
private[spark] val numExecutorsToAddPerResourceProfileId = new mutable.HashMap[Int, Int]
private[spark] val numExecutorsTargetPerResourceProfileId = new mutable.HashMap[Int, Int]
```

Scheduling loop (Lines 341-352):
1. Check for timed-out idle executors
2. Update target executor counts via `updateAndSyncNumExecutorsTarget()`
3. Remove idle executors via `removeExecutors()`

Executor addition algorithm (Lines 506-535):
- Exponential growth: doubles `numExecutorsToAdd` each round
- Bounded by `maxNumExecutors` and actual task demand
- Per-ResourceProfile tracking

#### CoarseGrainedSchedulerBackend
**File:** `/core/src/main/scala/org/apache/spark/scheduler/cluster/CoarseGrainedSchedulerBackend.scala`

Base implementation for all cluster managers (Lines 57-150):
- Implements `ExecutorAllocationClient` interface
- Tracks `requestedTotalExecutorsPerResourceProfile` (Line 88)
- Manages executor decommissioning state (Lines 107-117)

#### Kubernetes Pod Allocation
**File:** `/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/scheduler/cluster/k8s/ExecutorPodsAllocator.scala`

ResourceProfile-aware allocation (Lines 41-160):
```scala
protected val totalExpectedExecutorsPerResourceProfileId = new ConcurrentHashMap[Int, Int]()
protected val rpIdToResourceProfile = new mutable.HashMap[Int, ResourceProfile]

def setTotalExpectedExecutors(resourceProfileToTotalExecs: Map[ResourceProfile, Int]): Unit = {
  resourceProfileToTotalExecs.foreach { case (rp, numExecs) =>
    rpIdToResourceProfile.getOrElseUpdate(rp.id, rp)
    totalExpectedExecutorsPerResourceProfileId.put(rp.id, numExecs)
  }
}
```

#### YARN Scheduler Backend
**File:** `/resource-managers/yarn/src/main/scala/org/apache/spark/scheduler/cluster/YarnSchedulerBackend.scala`

Extends CoarseGrainedSchedulerBackend with YARN-specific features (Lines 46-150):
- AM endpoint communication for resource requests
- Push-based shuffle merger location tracking
- Locality-aware executor placement

### 4. Shuffle Service Implementations

#### External Shuffle Service (Standalone)
**File:** `/core/src/main/scala/org/apache/spark/deploy/ExternalShuffleService.scala`

Core service class (Lines 45-148):
```scala
class ExternalShuffleService(sparkConf: SparkConf, securityManager: SecurityManager) {
  private val blockHandler = newShuffleBlockHandler(transportConf)

  def start(): Unit = {
    transportContext = new TransportContext(transportConf, blockHandler, true)
    server = transportContext.createServer(port, bootstraps.asJava)
  }
}
```

#### YARN Shuffle Service
**File:** `/common/network-yarn/src/main/java/org/apache/spark/network/yarn/YarnShuffleService.java`

YARN AuxiliaryService implementation (Lines 101-619):

Service initialization (Lines 233-343):
- Overlay configuration support via `spark-shuffle-site.xml`
- Recovery database initialization (RocksDB by default)
- `MergedShuffleFileManager` for push-based shuffle
- SASL authentication integration

Application lifecycle (Lines 419-484):
```java
public void initializeApplication(ApplicationInitializationContext context) {
  // Register app secrets for authentication
  // Enable/disable metadata persistence per app
}

public void stopApplication(ApplicationTerminationContext context) {
  // Cleanup secrets and block handler state
}
```

### 5. Executor Decommissioning Strategies

#### ExecutorDecommissionInfo
**File:** `/core/src/main/scala/org/apache/spark/scheduler/ExecutorDecommissionInfo.scala`

Decommission message structure (Lines 27-40):
```scala
case class ExecutorDecommissionInfo(message: String, workerHost: Option[String] = None)

case class ExecutorDecommissionState(
    startTime: Long,
    workerHost: Option[String] = None)
```

#### BlockManagerDecommissioner
**File:** `/core/src/main/scala/org/apache/spark/storage/BlockManagerDecommissioner.scala`

Comprehensive block migration system (Lines 39-467):

**Shuffle Migration** (Lines 71-200):
- Producer/consumer model with per-peer threads
- Retry logic with configurable max failures
- Fallback storage support for failed migrations

**RDD Block Migration** (Lines 362-404):
```scala
private[storage] def decommissionRddCacheBlocks(): Boolean = {
  val replicateBlocksInfo = bm.getMigratableRDDBlocks()
  replicateBlocksInfo.map { replicateBlock =>
    migrateBlock(replicateBlock)
  }
}
```

**Migration Progress Tracking** (Lines 446-466):
```scala
private[storage] def lastMigrationInfo(): (Long, Boolean) = {
  // Returns (lastMigrationTimestamp, allBlocksMigrated)
}
```

### 6. Python/R Resource Propagation

#### Python Configuration
**File:** `/core/src/main/scala/org/apache/spark/internal/config/Python.scala`

PySpark executor memory setting (Lines 54-57):
```scala
val PYSPARK_EXECUTOR_MEMORY = ConfigBuilder("spark.executor.pyspark.memory")
  .version("2.4.0")
  .bytesConf(ByteUnit.MiB)
  .createOptional
```

#### ResourceProfile Integration
**File:** `/core/src/main/scala/org/apache/spark/resource/ResourceProfile.scala`

PySpark memory retrieval (Lines 106-108):
```scala
private[spark] def getPySparkMemory: Option[Long] = {
  executorResources.get(ResourceProfile.PYSPARK_MEM).map(_.amount)
}
```

Cluster manager resource calculation (Lines 513-566):
```scala
private[spark] def getResourcesForClusterManager(...): ExecutorResourcesOrDefaults = {
  // ...
  val pysparkMemToUseMiB = if (isPythonApp) pysparkMemoryMiB else 0L
  val totalMemMiB = executorMemoryMiB + memoryOverheadMiB + memoryOffHeapMiB + pysparkMemToUseMiB
}
```

#### Python ResourceProfile API
**File:** `/python/pyspark/resource/profile.py`

Python ResourceProfile class (Lines 31-182):
```python
class ResourceProfile:
    def __init__(self, _java_resource_profile=None, _exec_req=None, _task_req=None):
        # Supports both Py4J bridging and pure-Python construction
```

ResourceProfileBuilder (Lines 184-324):
```python
class ResourceProfileBuilder:
    def require(self, resourceRequest):
        # Handles both TaskResourceRequests and ExecutorResourceRequests
```

### 7. Stage-Level Scheduling with ResourceProfiles

#### DAGScheduler Integration
**File:** `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala`

ResourceProfile extraction from RDD DAG (Lines 716-736):
```scala
private[scheduler] def getShuffleDependenciesAndResourceProfiles(
    rdd: RDD[_]): (HashSet[ShuffleDependency[_, _, _]], HashSet[ResourceProfile]) = {
  val resourceProfiles = new HashSet[ResourceProfile]
  // Traverses RDD lineage collecting profiles
  Option(toVisit.getResourceProfile()).foreach(resourceProfiles += _)
}
```

ResourceProfile merging (Lines 583-640):
```scala
private[scheduler] def mergeResourceProfilesForStage(
    stageResourceProfiles: HashSet[ResourceProfile]): ResourceProfile = {
  if (stageResourceProfiles.size > 1) {
    if (shouldMergeResourceProfiles) {
      // Fold profiles together
      val mergedProfile = stageResourceProfiles.drop(1)
        .foldLeft(startResourceProfile)((a, b) => mergeResourceProfiles(a, b))
    } else {
      throw new IllegalArgumentException("Multiple ResourceProfiles specified...")
    }
  }
}
```

Merge implementation (Lines 621-640):
```scala
private[scheduler] def mergeResourceProfiles(r1: ResourceProfile, r2: ResourceProfile): ResourceProfile = {
  val mergedExecReq = r1.executorResources ++ r2.executorResources
  val mergedTaskReq = r1.taskResources ++ r2.taskResources

  if (mergedExecReq.isEmpty) {
    new TaskResourceProfile(mergedTaskReq)
  } else {
    new ResourceProfile(mergedExecReq, mergedTaskReq)
  }
}
```

---

## Architecture Diagrams

### Resource Management Flow

```mermaid
flowchart TB
    subgraph Application["Spark Application"]
        SC[SparkContext]
        RPM[ResourceProfileManager]
        DAG[DAGScheduler]
        TS[TaskSchedulerImpl]
    end

    subgraph ClusterManagers["Cluster Manager Abstraction"]
        ECM[ExternalClusterManager]

        subgraph YARN["YARN"]
            YCM[YarnClusterManager]
            YSB[YarnSchedulerBackend]
            AM[ApplicationMaster]
            YSS[YarnShuffleService]
        end

        subgraph K8s["Kubernetes"]
            KCM[KubernetesClusterManager]
            KSB[KubernetesClusterSchedulerBackend]
            EPA[ExecutorPodsAllocator]
        end

        subgraph Standalone["Standalone"]
            SSB[StandaloneSchedulerBackend]
            ESS[ExternalShuffleService]
        end
    end

    subgraph DynamicAlloc["Dynamic Allocation"]
        EAM[ExecutorAllocationManager]
        EM[ExecutorMonitor]
    end

    SC --> RPM
    SC --> DAG
    DAG --> TS
    TS --> ECM

    ECM --> YCM
    ECM --> KCM
    ECM --> SSB

    YCM --> YSB
    YSB --> AM
    AM --> YSS

    KCM --> KSB
    KSB --> EPA

    EAM --> TS
    EAM --> EM

    RPM --> EAM
```

### ResourceProfile Lifecycle

```mermaid
sequenceDiagram
    participant User
    participant RDD
    participant DAGScheduler
    participant RPManager as ResourceProfileManager
    participant EAM as ExecutorAllocationManager
    participant Backend as SchedulerBackend
    participant CM as ClusterManager

    User->>RDD: withResources(profile)
    RDD->>RPManager: Register profile
    RPManager-->>RDD: Profile ID

    User->>RDD: action()
    RDD->>DAGScheduler: submitJob
    DAGScheduler->>DAGScheduler: getShuffleDependenciesAndResourceProfiles
    DAGScheduler->>DAGScheduler: mergeResourceProfilesForStage
    DAGScheduler->>RPManager: addResourceProfile (if new)

    DAGScheduler->>EAM: Stage submitted event
    EAM->>EAM: Calculate target executors per profile
    EAM->>Backend: requestTotalExecutors(profileToCount)
    Backend->>CM: Request executors with profile
    CM-->>Backend: Executors allocated
    Backend-->>EAM: Allocation confirmed
```

### Executor Decommissioning Flow

```mermaid
flowchart TD
    subgraph Trigger["Decommission Triggers"]
        Scale[Scale Down Request]
        Node[Node Preemption]
        Idle[Idle Timeout]
    end

    subgraph Driver["Driver Side"]
        EAM[ExecutorAllocationManager]
        TSI[TaskSchedulerImpl]
        Backend[SchedulerBackend]
    end

    subgraph Executor["Executor Side"]
        BM[BlockManager]
        BMD[BlockManagerDecommissioner]

        subgraph Migration["Block Migration"]
            RDD_Mig[RDD Block Migration]
            Shuffle_Mig[Shuffle Block Migration]
        end
    end

    subgraph Peers["Peer Executors"]
        Peer1[Executor 1]
        Peer2[Executor 2]
        Fallback[Fallback Storage]
    end

    Scale --> EAM
    Node --> EAM
    Idle --> EAM

    EAM --> Backend
    Backend -->|decommissionExecutors| TSI
    TSI -->|DecommissionExecutor msg| BM
    BM --> BMD
    BMD --> RDD_Mig
    BMD --> Shuffle_Mig

    RDD_Mig -->|replicate| Peer1
    Shuffle_Mig -->|upload| Peer2
    Shuffle_Mig -->|fallback| Fallback
```

### Shuffle Service Architecture

```mermaid
flowchart LR
    subgraph Executors["Executors"]
        E1[Executor 1]
        E2[Executor 2]
        E3[Executor 3]
    end

    subgraph ShuffleServices["Shuffle Services"]
        subgraph YARN_SS["YARN Shuffle Service"]
            YSS[YarnShuffleService]
            EBH[ExternalBlockHandler]
            MSFM[MergedShuffleFileManager]
            DB[(RocksDB)]
        end

        subgraph Standalone_SS["Standalone Shuffle"]
            ESS[ExternalShuffleService]
            EBH2[ExternalBlockHandler]
        end
    end

    subgraph Storage["Local Storage"]
        Disk1[Shuffle Files]
        Disk2[Merged Files]
    end

    E1 -->|Register| YSS
    E2 -->|Write Shuffle| Disk1
    E3 -->|Fetch Shuffle| YSS

    YSS --> EBH
    YSS --> MSFM
    EBH --> DB
    MSFM --> Disk2

    ESS --> EBH2
```

---

## Code References Summary

| Component | File Path | Key Lines |
|-----------|-----------|-----------|
| ExternalClusterManager | `/core/src/main/scala/org/apache/spark/scheduler/ExternalClusterManager.scala` | 25-62 |
| KubernetesClusterManager | `/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/scheduler/cluster/k8s/KubernetesClusterManager.scala` | 35-199 |
| YarnClusterManager | `/resource-managers/yarn/src/main/scala/org/apache/spark/scheduler/cluster/YarnClusterManager.scala` | 26-56 |
| ResourceProfile | `/core/src/main/scala/org/apache/spark/resource/ResourceProfile.scala` | 50-570 |
| ResourceProfileManager | `/core/src/main/scala/org/apache/spark/resource/ResourceProfileManager.scala` | 40-178 |
| ResourceUtils | `/core/src/main/scala/org/apache/spark/resource/ResourceUtils.scala` | 134-504 |
| ExecutorAllocationManager | `/core/src/main/scala/org/apache/spark/ExecutorAllocationManager.scala` | 102-1030 |
| CoarseGrainedSchedulerBackend | `/core/src/main/scala/org/apache/spark/scheduler/cluster/CoarseGrainedSchedulerBackend.scala` | 57-150 |
| YarnSchedulerBackend | `/resource-managers/yarn/src/main/scala/org/apache/spark/scheduler/cluster/YarnSchedulerBackend.scala` | 46-150 |
| ExecutorPodsAllocator | `/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/scheduler/cluster/k8s/ExecutorPodsAllocator.scala` | 41-200 |
| ExternalShuffleService | `/core/src/main/scala/org/apache/spark/deploy/ExternalShuffleService.scala` | 45-192 |
| YarnShuffleService | `/common/network-yarn/src/main/java/org/apache/spark/network/yarn/YarnShuffleService.java` | 101-619 |
| BlockManagerDecommissioner | `/core/src/main/scala/org/apache/spark/storage/BlockManagerDecommissioner.scala` | 39-467 |
| ExecutorDecommissionInfo | `/core/src/main/scala/org/apache/spark/scheduler/ExecutorDecommissionInfo.scala` | 27-40 |
| DAGScheduler (ResourceProfile) | `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala` | 520-530, 583-640, 716-736 |
| Python Config | `/core/src/main/scala/org/apache/spark/internal/config/Python.scala` | 54-57 |
| Python ResourceProfile | `/python/pyspark/resource/profile.py` | 31-324 |

---

*This analysis was conducted directly from the Apache Spark source code repository without external references.*
