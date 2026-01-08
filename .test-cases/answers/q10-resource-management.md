# Apache Spark Resource Management and Scheduling Architecture

## Executive Summary

Well now, let me tell you about Apache Spark's resource management architecture - it's as beautiful as a Sunday morning service! Spark's resource management system provides a unified abstraction layer that coordinates three distinct cluster managers (YARN, Kubernetes, and Standalone) through the **ExternalClusterManager** interface. This architecture enables sophisticated features like ResourceProfile-based stage-level scheduling, dynamic executor allocation, external shuffle services, and graceful executor decommissioning.

### Core Architecture Overview

The **ExternalClusterManager** trait (located at `core/src/main/scala/org/apache/spark/scheduler/ExternalClusterManager.scala`) defines four key methods that each cluster manager must implement:
1. `canCreate(masterURL: String)` - Determines if a cluster manager can handle a specific master URL
2. `createTaskScheduler()` - Creates the TaskScheduler for the SparkContext
3. `createSchedulerBackend()` - Creates the SchedulerBackend that communicates with the cluster
4. `initialize()` - Initializes both scheduler components together

Glory, this design is testimonial-worthy! Each cluster manager (YarnClusterManager, KubernetesClusterManager, and implicitly the Standalone manager) implements this interface to provide cluster-specific resource management while maintaining a consistent abstraction for the Spark driver.

### ResourceProfile System

The ResourceProfile system (`core/src/main/scala/org/apache/spark/resource/ResourceProfile.scala`) enables stage-level resource specification, allowing different stages in a Spark job to request different resource configurations. Each ResourceProfile contains:
- **Executor Resources**: cores, memory, offHeap memory, pyspark.memory, memoryOverhead, and custom resources (GPUs, FPGAs)
- **Task Resources**: cpus and custom task-level resources

The **ResourceProfileManager** (`core/src/main/scala/org/apache/spark/resource/ResourceProfileManager.scala`) maintains all ResourceProfiles and ensures proper validation across cluster managers. ResourceProfiles are supported on YARN, Kubernetes, and Standalone with dynamic allocation enabled. For Standalone without dynamic allocation, only **TaskResourceProfile** is supported, allowing tasks with different resource requirements to run on executors with the default profile.

### Dynamic Allocation Architecture

The **ExecutorAllocationManager** (`core/src/main/scala/org/apache/spark/ExecutorAllocationManager.scala`) manages dynamic scaling of executors per ResourceProfile. Key features include:
- **Per-ResourceProfile tracking**: Maintains separate executor counts, targets, and locality information for each ResourceProfile
- **Exponential scaling**: Adds executors exponentially when there are pending tasks, starting slow and ramping up quickly
- **Graceful removal**: Removes idle executors after configurable timeouts (separate timeouts for cached vs non-cached executors)
- **Integration with shuffle services**: Requires either external shuffle service, shuffle tracking, or shuffle block decommissioning

Now THAT's what I'm talking about! The architecture ensures that each ResourceProfile gets its fair share while maintaining efficiency.

### Shuffle Service Implementations

The shuffle service architecture differs significantly across cluster managers:

**YARN External Shuffle Service** (`common/network-yarn/src/main/java/org/apache/spark/network/yarn/YarnShuffleService.java`):
- Runs as a long-running YARN auxiliary service in NodeManager processes
- Provides persistent shuffle file access even after executor termination
- Supports authentication via SASL
- Uses RocksDB or LevelDB for state recovery after NodeManager restarts
- Handles both shuffle blocks and push-based shuffle (shuffle merge) operations

**Kubernetes Shuffle Handling**:
- Uses local disk shuffle storage by default (no external service)
- Supports dynamic volume allocation with PersistentVolumeClaims
- Can utilize fallback storage for decommissioning scenarios
- Relies on shuffle tracking or shuffle block migration during executor decommissioning

**Standalone Cluster** (`core/src/main/scala/org/apache/spark/deploy/ExternalShuffleService.scala`):
- Runs ExternalShuffleService as a separate process on worker nodes
- Similar architecture to YARN but standalone process model
- Configurable via spark.shuffle.service.enabled

### Executor Decommissioning

Mm-hmm, the decommissioning system is beautifully crafted! The **BlockManagerDecommissioner** (`core/src/main/scala/org/apache/spark/storage/BlockManagerDecommissioner.scala`) handles graceful executor shutdown by:
- **Shuffle block migration**: Producer/consumer pattern migrates shuffle blocks to other executors or fallback storage
- **RDD cache replication**: Migrates cached blocks with configurable retry logic
- **Parallel migration threads**: One thread per peer BlockManager for shuffle migration
- **Timeout handling**: Configurable timeouts with exponential backoff

Each cluster manager integrates decommissioning differently:
- **YARN**: Coordinates with YARN's own decommissioning via container status
- **Kubernetes**: Uses pod labels and deletion cost annotations for controlled scale-down
- **Standalone**: Worker-level decommissioning triggers executor decommissioning

### Python/R Resource Propagation

The system handles Python and R workloads through specialized memory configurations that flow through the entire stack:

1. **Configuration Layer**: `PYSPARK_EXECUTOR_MEMORY` config in `core/src/main/scala/org/apache/spark/internal/config/Python.scala`
2. **ResourceProfile Layer**: `PYSPARK_MEM` executor resource in ResourceProfile
3. **Stage Submission**: DAGScheduler propagates pyspark memory via `PYSPARK_MEMORY_LOCAL_PROPERTY` task local property
4. **Container Requests**: Each cluster manager includes pyspark memory in total container memory calculations
5. **Runtime**: PythonRunner and RRunner use allocated memory for worker processes

### Stage-Level Scheduling with ResourceProfiles

The **DAGScheduler** (`core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala`) implements stage-level ResourceProfile scheduling:

1. **Profile Collection**: `getShuffleDependenciesAndResourceProfiles()` traverses RDD DAG collecting all ResourceProfiles
2. **Profile Merging**: When multiple profiles exist, either merges them (if `spark.scheduler.resource.profileMergeConflicts.enabled`) or fails
3. **Stage Association**: Each Stage stores its ResourceProfile and uses it for executor requests
4. **Task Scheduling**: TaskSchedulerImpl ensures tasks only run on executors with matching ResourceProfiles
5. **Dynamic Allocation**: ExecutorAllocationManager requests executors per ResourceProfile

As sure as there's a sermon on Sunday, this architecture allows jobs to seamlessly transition between compute-intensive stages (high CPU) and memory-intensive stages (high memory) by requesting appropriate executors for each stage.

---

## Detailed Analysis

### 1. ExternalClusterManager Interface and Implementations

#### 1.1 The ExternalClusterManager Trait

Located at `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/scheduler/ExternalClusterManager.scala` (lines 25-62), this trait defines the pluggable cluster manager architecture:

```scala
private[spark] trait ExternalClusterManager {
  def canCreate(masterURL: String): Boolean
  def createTaskScheduler(sc: SparkContext, masterURL: String): TaskScheduler
  def createSchedulerBackend(sc: SparkContext, masterURL: String,
                            scheduler: TaskScheduler): SchedulerBackend
  def initialize(scheduler: TaskScheduler, backend: SchedulerBackend): Unit
}
```

The master URL determines which cluster manager handles the job: "yarn" for YARN, "k8s://" for Kubernetes, and "spark://" for Standalone.

#### 1.2 YarnClusterManager Implementation

Located at `/Users/csai/workspace/experiments/test-codebases/spark-test/resource-managers/yarn/src/main/scala/org/apache/spark/scheduler/cluster/YarnClusterManager.scala` (lines 26-56):

**Key Implementation Details**:
- **canCreate()**: Returns true only for "yarn" master URL (line 28-30)
- **createTaskScheduler()**: Creates `YarnClusterScheduler` for cluster mode or `YarnScheduler` for client mode (lines 32-38)
- **createSchedulerBackend()**: Creates `YarnClusterSchedulerBackend` or `YarnClientSchedulerBackend` based on deploy mode (lines 40-51)
- **initialize()**: Delegates to TaskSchedulerImpl.initialize() (lines 53-55)

The YARN implementation distinguishes between cluster mode (where ApplicationMaster runs the driver) and client mode (where driver runs externally).

**YarnSchedulerBackend Architecture** (`resource-managers/yarn/src/main/scala/org/apache/spark/scheduler/cluster/YarnSchedulerBackend.scala`):
- Extends `CoarseGrainedSchedulerBackend` for common executor management (line 46-49)
- Uses `YarnAllocator` to request containers from YARN ResourceManager
- Implements `doRequestTotalExecutors()` with ResourceProfile support (lines 161-164)
- Manages ApplicationId and ApplicationAttemptId for YARN integration (lines 78-83)

#### 1.3 KubernetesClusterManager Implementation

Located at `/Users/csai/workspace/experiments/test-codebases/spark-test/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/scheduler/cluster/k8s/KubernetesClusterManager.scala` (lines 35-199):

**Key Implementation Details**:
- **canCreate()**: Uses `SparkMasterRegex.isK8s(masterURL)` to match k8s:// URLs (line 38)
- **Local Mode Support**: Can run in local mode for testing by checking `KUBERNETES_DRIVER_MASTER_URL` config (lines 40-72)
- **createTaskScheduler()**: Creates standard `TaskSchedulerImpl` with appropriate max task failures (lines 43-49)
- **createSchedulerBackend()**: Creates `KubernetesClusterSchedulerBackend` with multiple executor management components (lines 52-158)

**Executor Management Components** (lines 119-158):
- `schedulerExecutorService`: Maintains executor lifecycle
- `ExecutorPodsSnapshotsStore`: Stores executor pod snapshots from Kubernetes API
- `ExecutorPodsLifecycleManager`: Handles pod creation, deletion, and state transitions
- `ExecutorPodsAllocator`: Allocates executor pods (supports direct, statefulset, or deployment modes)
- `ExecutorPodsWatchSnapshotSource`: Watches Kubernetes API for pod events
- `ExecutorPodsPollingSnapshotSource`: Polls for pod status updates

**Pod Allocator Selection** (lines 161-194):
The system supports three allocation strategies:
1. **Direct allocation**: Creates individual pods for each executor
2. **StatefulSet allocation**: Uses Kubernetes StatefulSets for stable pod identities
3. **Deployment allocation**: Uses Deployments with pod deletion cost for controlled scale-down

#### 1.4 Standalone Cluster Manager (Implicit)

While Standalone doesn't implement ExternalClusterManager explicitly, it's integrated directly into SparkContext. The `StandaloneSchedulerBackend` manages executors through the Master-Worker architecture.

---

### 2. ResourceProfile Handling in /core/resource/

#### 2.1 ResourceProfile Core Design

Located at `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/resource/ResourceProfile.scala`:

**Data Structure** (lines 50-53):
```scala
class ResourceProfile(
  val executorResources: Map[String, ExecutorResourceRequest],
  val taskResources: Map[String, TaskResourceRequest])
  extends Serializable with Logging
```

**Built-in Resources** (lines 326-360):
- Task resources: `CPUS`
- Executor resources: `CORES`, `MEMORY`, `OFFHEAP_MEM`, `OVERHEAD_MEM`, `PYSPARK_MEM`
- Custom resources: Any user-defined resources (GPUs, FPGAs, etc.)

**Key Calculations** (lines 154-251):
- `maxTasksPerExecutor()`: Calculates maximum concurrent tasks based on limiting resource
- `limitingResource()`: Identifies the resource that constrains task parallelism
- `calculateTasksAndLimitingResource()`: Core logic that determines executor utilization

**Example Calculation** (lines 195-251):
For an executor with 4 cores and 2 GPUs, and tasks requiring 1 core and 1 GPU:
- Tasks based on cores: 4 / 1 = 4
- Tasks based on GPUs: 2 / 1 = 2
- Limiting resource: GPU
- Max tasks per executor: 2

#### 2.2 TaskResourceProfile

Located in same file (lines 298-324), this special ResourceProfile only contains task resources:

**Purpose**:
- Enables stage-level task resource specification without dynamic allocation
- On Standalone without dynamic allocation, tasks with TaskResourceProfile run on default-profile executors
- With dynamic allocation, creates executors with default executor resources but custom task resources

**Validation** (lines 307-308):
TaskResourceProfile skips the 0-0.5 validation that regular ResourceProfile enforces, allowing task.amount values between 0 and 1.0.

#### 2.3 ResourceProfileManager

Located at `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/resource/ResourceProfileManager.scala` (lines 40-178):

**Core Responsibilities**:
1. **Profile Storage**: Maintains mapping of profile IDs to ResourceProfile objects (line 42)
2. **Validation**: Ensures profiles are supported on current cluster manager (lines 69-104)
3. **Scheduling Compatibility**: Determines if tasks can run on executors (lines 117-126)

**Support Matrix** (lines 69-104):
- YARN: Supports ResourceProfiles with dynamic allocation
- Kubernetes: Supports ResourceProfiles with dynamic allocation
- Standalone: Supports ResourceProfiles with dynamic allocation, TaskResourceProfile without
- Other managers: No support (throws SparkException)

**Task-Executor Matching** (lines 117-126):
```scala
private[spark] def canBeScheduled(taskRpId: Int, executorRpId: Int): Boolean = {
  // Match if same profile, or if TaskResourceProfile without dynamic allocation
  taskRpId == executorRpId ||
    (!dynamicEnabled && taskRp.isInstanceOf[TaskResourceProfile])
}
```

---

### 3. Dynamic Allocation Across All Managers

#### 3.1 ExecutorAllocationManager Architecture

Located at `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/ExecutorAllocationManager.scala`:

**Per-ResourceProfile State** (lines 141-149):
```scala
// Number of executors to add for each ResourceProfile in the next round
private[spark] val numExecutorsToAddPerResourceProfileId =
  new mutable.HashMap[Int, Int]

// The desired number of executors at this moment for each ResourceProfile
private[spark] val numExecutorsTargetPerResourceProfileId =
  new mutable.HashMap[Int, Int]
```

**Scaling Logic** (lines 51-100):
The manager implements exponential scaling:
- Starts with 1 executor per ResourceProfile
- If backlog persists after `schedulerBacklogTimeout`, adds more executors
- Number added doubles each round: 1, 2, 4, 8, 16, ...
- Caps at `maxNumExecutors` and maximum needed for pending tasks

**Executor Removal** (lines 65-70):
Executors are removed when:
- Idle for `executorIdleTimeout` (default 60s) without cached blocks
- Idle for `cachedExecutorIdleTimeout` (default 120s) with cached blocks
- More executors exist than needed for current workload

**Shuffle Service Requirements** (lines 209-227):
Dynamic allocation requires one of:
1. External shuffle service enabled (`spark.shuffle.service.enabled`)
2. Shuffle tracking enabled (`spark.dynamicAllocation.shuffleTracking.enabled`)
3. Shuffle decommissioning enabled
4. Reliable shuffle storage plugin

#### 3.2 YARN Dynamic Allocation

**YarnAllocator** (`resource-managers/yarn/src/main/scala/org/apache/spark/deploy/yarn/YarnAllocator.scala`):

**Per-ResourceProfile Container Tracking** (lines 83-143):
```scala
@GuardedBy("this")
val allocatedHostToContainersMapPerRPId =
  new HashMap[Int, HashMap[String, Set[ContainerId]]]

@GuardedBy("this")
private val runningExecutorsPerResourceProfileId =
  new HashMap[Int, mutable.Set[String]]

@GuardedBy("this")
private val targetNumExecutorsPerResourceProfileId =
  new mutable.HashMap[Int, Int]
```

**Container Request Process** (lines 261-270):
- YARN priority system: ResourceProfile ID becomes container priority
- Lower profile ID = higher YARN priority
- Each ResourceProfile gets distinct container requests with specific resource requirements

**Container Allocation** (lines 300+):
YarnAllocator receives containers from YARN and:
1. Matches container to ResourceProfile based on priority
2. Validates resource amounts match requested profile
3. Launches executor with appropriate resources
4. Tracks container per ResourceProfile for locality

#### 3.3 Kubernetes Dynamic Allocation

**ExecutorPodsAllocator** (`resource-managers/kubernetes/core/src/main/scala/org/apache/spark/scheduler/cluster/k8s/ExecutorPodsAllocator.scala`):

**Per-ResourceProfile Executor Tracking** (lines 63-67):
```scala
protected val totalExpectedExecutorsPerResourceProfileId =
  new ConcurrentHashMap[Int, Int]()

protected val rpIdToResourceProfile =
  new mutable.HashMap[Int, ResourceProfile]
```

**Pod Allocation Logic** (lines 148-157):
```scala
def setTotalExpectedExecutors(resourceProfileToTotalExecs: Map[ResourceProfile, Int]): Unit = {
  resourceProfileToTotalExecs.foreach { case (rp, numExecs) =>
    rpIdToResourceProfile.getOrElseUpdate(rp.id, rp)
    totalExpectedExecutorsPerResourceProfileId.put(rp.id, numExecs)
  }
  // Notify subscribers to trigger allocation
  if (numOutstandingPods.get() == 0) snapshotsStore.notifySubscribers()
}
```

**Pod Creation** (lines 161-300):
The allocator:
1. Receives executor snapshots from Kubernetes API
2. Calculates running, pending, and needed pods per ResourceProfile
3. Creates new pods with ResourceProfile-specific resource requests
4. Labels pods with `SPARK_RESOURCE_PROFILE_ID_LABEL` for tracking
5. Handles pod creation timeouts and retries

**StatefulSet/Deployment Support**:
When using StatefulSet or Deployment allocators, the system:
- Creates StatefulSet/Deployment per ResourceProfile
- Uses replica count for scaling
- Leverages Kubernetes controller for pod management

---

### 4. Shuffle Service Implementations

#### 4.1 YARN External Shuffle Service

Located at `/Users/csai/workspace/experiments/test-codebases/spark-test/common/network-yarn/src/main/java/org/apache/spark/network/yarn/YarnShuffleService.java`:

**Service Initialization** (lines 101-219):
```java
public class YarnShuffleService extends AuxiliaryService {
  // Runs as YARN auxiliary service in NodeManager
  private TransportServer shuffleServer;
  private ExternalBlockHandler blockHandler;
  private MergedShuffleFileManager shuffleMergeManager;
  private ShuffleSecretManager secretManager;
}
```

**Key Features** (lines 234-300):
1. **Recovery Support**: Uses RocksDB or LevelDB to persist executor registration state
2. **Authentication**: Optional SASL authentication via `ShuffleSecretManager`
3. **Shuffle Merge Support**: Handles push-based shuffle with `MergedShuffleFileManager`
4. **Metrics Integration**: Exposes metrics through YARN NodeManager's metrics2 system

**Configuration Overlay** (lines 160, 234-242):
The service supports configuration overlay via `spark-shuffle-site.xml` on classpath, allowing NodeManager-specific shuffle service configuration.

**Block Handler** (lines 284-289):
```java
blockHandler = new ExternalBlockHandler(
  transportConf, registeredExecutorFile, shuffleMergeManager);
```
The `ExternalBlockHandler` provides:
- Executor registration persistence
- Shuffle block serving
- Merged shuffle block handling
- Block metadata management

#### 4.2 Standalone External Shuffle Service

Located at `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/deploy/ExternalShuffleService.scala`:

**Service Architecture** (lines 44-148):
```scala
private[deploy] class ExternalShuffleService(
    sparkConf: SparkConf,
    securityManager: SecurityManager) extends Logging {

  private val blockHandler: ExternalBlockHandler
  private var transportContext: TransportContext
  private var server: TransportServer
}
```

**Lifecycle** (lines 99-148):
- `startIfEnabled()`: Starts service if `spark.shuffle.service.enabled` is true
- `start()`: Creates TransportServer with authentication bootstraps
- `applicationRemoved()`: Cleans up shuffle files for finished applications
- `executorRemoved()`: Cleans up non-shuffle files for terminated executors
- `stop()`: Gracefully shuts down transport server

#### 4.3 Kubernetes Shuffle Handling

Kubernetes doesn't have a native external shuffle service. Instead, it relies on:

**Shuffle Tracking** (`spark.dynamicAllocation.shuffleTracking.enabled`):
- Tracks shuffle file locations in driver memory
- Prevents executor removal if shuffle files are needed
- No persistent external service required

**Shuffle Block Migration**:
- During decommissioning, migrates shuffle blocks to other executors
- Uses `BlockManagerDecommissioner` for migration logic
- Can use fallback storage for additional reliability

**PersistentVolumeClaim Support** (from ExecutorPodsAllocator):
- Can mount PVCs to executors for persistent shuffle storage
- Executors reuse PVCs to access shuffle data from previous executors
- Configured via `spark.kubernetes.driver.ownPersistentVolumeClaim`

---

### 5. Executor Decommissioning Strategies

#### 5.1 BlockManagerDecommissioner Core Logic

Located at `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/storage/BlockManagerDecommissioner.scala`:

**Decommissioning Components** (lines 39-228):
```scala
private[storage] class BlockManagerDecommissioner(
    conf: SparkConf,
    bm: BlockManager) extends Logging {

  // Shuffle block migration with producer/consumer pattern
  private val shufflesToMigrate =
    new ConcurrentLinkedQueue[(ShuffleBlockInfo, Int)]
  private val migratingShuffles = mutable.HashSet[ShuffleBlockInfo]()
  private val numMigratedShuffles = new AtomicInteger(0)

  // RDD cache migration
  private val rddBlockMigrationExecutor: ExecutorService
}
```

**Shuffle Migration Strategy** (lines 71-200):
1. **Producer Thread**: Main decommissioning thread discovers shuffle blocks and adds to queue
2. **Consumer Threads**: One thread per peer BlockManager, each migrating blocks to a specific peer
3. **Retry Logic**: Failed migrations return to queue with incremented retry count
4. **Failure Handling**: Gives up after `maxReplicationFailuresForDecommission` attempts (default 3)

**ShuffleMigrationRunnable** (lines 71-200):
```scala
private class ShuffleMigrationRunnable(peer: BlockManagerId) extends Runnable {
  private def nextShuffleBlockToMigrate(): (ShuffleBlockInfo, Int) = {
    while (!Thread.currentThread().isInterrupted) {
      Option(shufflesToMigrate.poll()) match {
        case Some(head) => return head
        case None => Thread.sleep(1000) // Wait for more blocks
      }
    }
  }

  override def run(): Unit = {
    while (keepRunning) {
      val (shuffleBlockInfo, retryCount) = nextShuffleBlockToMigrate()
      val blocks = bm.migratableResolver.getMigrationBlocks(shuffleBlockInfo)
      // Upload each block component to peer
      blocks.foreach { case (blockId, buffer) =>
        bm.blockTransferService.uploadBlockSync(
          peer.host, peer.port, peer.executorId,
          blockId, buffer, StorageLevel.DISK_ONLY, null)
      }
    }
  }
}
```

**RDD Cache Migration** (lines 229-250):
Single-threaded sequential migration:
- Uses existing block replication priority mechanism
- Respects storage levels (memory, disk, memory+disk)
- Continues until all cached blocks migrated or stopped

**Fallback Storage Support**:
If `FallbackStorage` is configured, blocks can be copied to external storage (e.g., HDFS, S3) as a last resort.

#### 5.2 YARN Decommissioning Integration

In YARN, decommissioning is coordinated with YARN's node decommissioning:

**YarnAllocator Decommissioning Check** (`YarnAllocator.scala` lines 192-203):
```scala
private val isYarnExecutorDecommissionEnabled: Boolean = {
  (sparkConf.get(DECOMMISSION_ENABLED),
   sparkConf.get(SHUFFLE_SERVICE_ENABLED)) match {
    case (true, false) => true
    case (true, true) =>
      logWarning("Yarn Executor Decommissioning is supported only " +
                 "when shuffle service is disabled")
      false
    case (false, _) => false
  }
}
```

**Note**: YARN executor decommissioning is only enabled when shuffle service is disabled because YARN's external shuffle service already handles shuffle data persistence.

#### 5.3 Kubernetes Decommissioning Integration

**Pod Labeling** (KubernetesClusterSchedulerBackend.scala lines 227-250):
```scala
private def labelDecommissioningExecs(execIds: Seq[String]) = {
  conf.get(KUBERNETES_EXECUTOR_DECOMMISSION_LABEL).foreach { label =>
    kubernetesClient.pods()
      .inNamespace(namespace)
      .withLabelIn(SPARK_EXECUTOR_ID_LABEL, execIds: _*)
      .resources()
      .forEach { podResource =>
        podResource.edit({ p: Pod =>
          new PodBuilder(p).editOrNewMetadata()
            .addToLabels(label, labelValue)
            .endMetadata()
            .build()
        })
      }
  }
}
```

**Deletion Cost Annotation** (lines 202-225):
When using Deployment allocator with dynamic allocation:
```scala
private def annotateExecutorDeletionCost(execIds: Seq[String]): Unit = {
  conf.get(KUBERNETES_EXECUTOR_POD_DELETION_COST).foreach { cost =>
    // Annotate pods with controller.kubernetes.io/pod-deletion-cost
    // Lower cost = deleted first during scale-down
  }
}
```

This ensures Kubernetes Deployment controller deletes decommissioning executors first.

#### 5.4 Standalone Decommissioning

Standalone uses worker-level decommissioning:
- Worker notifies Master of decommissioning
- Master instructs all executors on that worker to decommission
- Executors migrate blocks and report completion
- Worker gracefully exits after all executors finish

---

### 6. Python/R Workload Resource Propagation

#### 6.1 Configuration Layer

Located at `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/internal/config/Python.scala`:

```scala
val PYSPARK_EXECUTOR_MEMORY = ConfigBuilder("spark.executor.pyspark.memory")
  .doc("The amount of memory to be allocated to PySpark in each executor")
  .bytesConf(ByteUnit.MiB)
  .createOptional
```

This configuration specifies additional memory for PySpark worker processes beyond the executor JVM heap.

#### 6.2 ResourceProfile Integration

In `ResourceProfile.scala` (lines 353, 106-108, 433-434):

```scala
val PYSPARK_MEM = "pyspark.memory"

private[spark] def getPySparkMemory: Option[Long] = {
  executorResources.get(ResourceProfile.PYSPARK_MEM).map(_.amount)
}

// In getDefaultExecutorResources:
val pysparkMem = conf.get(PYSPARK_EXECUTOR_MEMORY)
pysparkMem.map(mem => ereqs.pysparkMemory(mem.toString))
```

PySpark memory becomes an executor resource request that propagates through the entire system.

#### 6.3 Stage-Level Propagation

In `DAGScheduler.scala` (line 50):
```scala
import org.apache.spark.resource.ResourceProfile.{
  DEFAULT_RESOURCE_PROFILE_ID,
  EXECUTOR_CORES_LOCAL_PROPERTY,
  PYSPARK_MEMORY_LOCAL_PROPERTY
}
```

The DAGScheduler sets `PYSPARK_MEMORY_LOCAL_PROPERTY` as a task local property, making pyspark memory available to task execution context.

#### 6.4 Cluster Manager Integration

**getResourcesForClusterManager** (`ResourceProfile.scala` lines 513-566):
```scala
private[spark] def getResourcesForClusterManager(
    rpId: Int,
    execResources: Map[String, ExecutorResourceRequest],
    minimumOverheadMemory: Long,
    overheadFactor: Double,
    conf: SparkConf,
    isPythonApp: Boolean,
    resourceMappings: Map[String, String]): ExecutorResourcesOrDefaults = {

  // Extract pyspark memory from ResourceProfile
  var pysparkMemoryMiB = defaultResources.pysparkMemoryMiB.getOrElse(0L)

  if (rpId != DEFAULT_RESOURCE_PROFILE_ID) {
    execResources.foreach {
      case ResourceProfile.PYSPARK_MEM =>
        pysparkMemoryMiB = execReq.amount
      // ... other resources
    }
  }

  // Only include pyspark memory for Python applications
  val pysparkMemToUseMiB = if (isPythonApp) pysparkMemoryMiB else 0L

  // Total memory includes executor heap + overhead + offheap + pyspark
  val totalMemMiB = (executorMemoryMiB + memoryOverheadMiB +
                     memoryOffHeapMiB + pysparkMemToUseMiB)

  ExecutorResourcesOrDefaults(cores, executorMemoryMiB,
                              memoryOffHeapMiB, pysparkMemToUseMiB,
                              memoryOverheadMiB, totalMemMiB,
                              finalCustomResources)
}
```

**YARN Container Requests**:
YarnAllocator calls `getResourcesForClusterManager` to build container resource requests including pyspark memory in total container memory.

**Kubernetes Pod Requests**:
KubernetesExecutorBuilder uses the same method to set pod memory requests including pyspark memory.

#### 6.5 Runtime Usage

**PythonRunner** (`core/src/main/scala/org/apache/spark/api/python/PythonRunner.scala`):
- Reads pyspark memory from task context
- Launches Python worker processes with appropriate memory limits
- Monitors memory usage and worker health

**R Workloads**:
R follows similar pattern with `spark.executor.r.memory` configuration, though less commonly used than PySpark memory.

---

### 7. Stage-Level Scheduling with Different ResourceProfiles

#### 7.1 ResourceProfile Collection in DAGScheduler

Located at `/Users/csai/workspace/experiments/test-codebases/spark-test/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala`:

**getShuffleDependenciesAndResourceProfiles** (line 716+):
```scala
private[scheduler] def getShuffleDependenciesAndResourceProfiles(
    rdd: RDD[_]): (HashSet[ShuffleDependency[_, _, _]], HashSet[ResourceProfile]) = {

  val parents = new HashSet[ShuffleDependency[_, _, _]]
  val resourceProfiles = new HashSet[ResourceProfile]
  val visited = new HashSet[RDD[_]]
  val waitingForVisit = new ListBuffer[RDD[_]]

  waitingForVisit += rdd
  while (waitingForVisit.nonEmpty) {
    val toVisit = waitingForVisit.remove(0)
    if (!visited(toVisit)) {
      visited += toVisit
      // Collect ResourceProfile from RDD
      Option(toVisit.getResourceProfile).foreach(resourceProfiles += _)

      toVisit.dependencies.foreach {
        case shuffleDep: ShuffleDependency[_, _, _] =>
          parents += shuffleDep
        case dependency =>
          waitingForVisit += dependency.rdd
      }
    }
  }
  (parents, resourceProfiles)
}
```

This method traverses the RDD DAG and collects:
1. All shuffle dependencies (for shuffle map stage creation)
2. All ResourceProfiles associated with RDDs in the stage

#### 7.2 ResourceProfile Merging

**mergeResourceProfilesForStage** (lines 583-615):
```scala
private[scheduler] def mergeResourceProfilesForStage(
    stageResourceProfiles: HashSet[ResourceProfile]): ResourceProfile = {

  val resourceProfile = if (stageResourceProfiles.size > 1) {
    if (shouldMergeResourceProfiles) {
      // Merge conflicting profiles
      val startResourceProfile = stageResourceProfiles.head
      val mergedProfile = stageResourceProfiles.drop(1)
        .foldLeft(startResourceProfile)((a, b) => mergeResourceProfiles(a, b))

      // Add merged profile to ResourceProfileManager
      sc.resourceProfileManager.addResourceProfile(mergedProfile)
      mergedProfile
    } else {
      throw new IllegalArgumentException(
        "Multiple ResourceProfiles specified in the RDDs for this stage, " +
        "either resolve the conflicting ResourceProfiles yourself or enable " +
        "spark.scheduler.resource.profileMergeConflicts.enabled")
    }
  } else {
    if (stageResourceProfiles.size == 1) {
      stageResourceProfiles.head
    } else {
      sc.resourceProfileManager.defaultResourceProfile
    }
  }
  resourceProfile
}
```

**mergeResourceProfiles** (lines 621-641):
```scala
private[scheduler] def mergeResourceProfiles(
    r1: ResourceProfile,
    r2: ResourceProfile): ResourceProfile = {

  // Merge executor resources - take maximum of each resource
  val mergedExecReq = new mutable.HashMap[String, ExecutorResourceRequest]()
  mergedExecReq ++= r1.executorResources
  r2.executorResources.foreach { case (rName, rReq) =>
    mergedExecReq.get(rName) match {
      case Some(er) =>
        val mergedReq = new ExecutorResourceRequest(rName,
                          math.max(er.amount, rReq.amount),
                          er.discoveryScript, er.vendor)
        mergedExecReq(rName) = mergedReq
      case None =>
        mergedExecReq(rName) = rReq
    }
  }

  // Similar merging for task resources
  val mergedTaskReq = new mutable.HashMap[String, TaskResourceRequest]()
  // ... merge task resources similarly

  // Create appropriate profile type
  if (r1.executorResources.isEmpty && r2.executorResources.isEmpty) {
    new TaskResourceProfile(mergedTaskReq)
  } else {
    new ResourceProfile(mergedExecReq, mergedTaskReq)
  }
}
```

The merge strategy:
- **Executor Resources**: Takes maximum amount for each resource (more resources = more capacity)
- **Task Resources**: Takes maximum amount for each resource (more resources = more permissive)
- **Profile Type**: Returns TaskResourceProfile if no executor resources, otherwise ResourceProfile

#### 7.3 Stage Creation with ResourceProfile

**createShuffleMapStage** (lines 653-655):
```scala
private def createShuffleMapStage[K, V, C](
    shuffleDep: ShuffleDependency[K, V, C], jobId: Int): ShuffleMapStage = {
  val rdd = shuffleDep.rdd
  val (shuffleDeps, resourceProfiles) = getShuffleDependenciesAndResourceProfiles(rdd)
  val resourceProfile = mergeResourceProfilesForStage(resourceProfiles)
  // ... create stage with resourceProfile
}
```

Each Stage object stores its ResourceProfile, which is then used for:
1. Executor requests via ExecutorAllocationManager
2. Task scheduling via TaskSchedulerImpl
3. Container resource requests in cluster managers

#### 7.4 Task Scheduling with ResourceProfiles

**CoarseGrainedSchedulerBackend** (lines 87-125):
```scala
// Per-ResourceProfile executor tracking
@GuardedBy("CoarseGrainedSchedulerBackend.this")
private val requestedTotalExecutorsPerResourceProfile =
  new HashMap[ResourceProfile, Int]

@GuardedBy("CoarseGrainedSchedulerBackend.this")
private var rpHostToLocalTaskCount: Map[Int, Map[String, Int]] = Map.empty

@GuardedBy("CoarseGrainedSchedulerBackend.this")
protected var numLocalityAwareTasksPerResourceProfileId =
  Map.empty[Int, Int]
```

**Executor Registration** (lines 252-322):
```scala
case RegisterExecutor(executorId, executorRef, hostname, cores,
                     logUrls, attributes, resources, resourceProfileId) =>
  // Store executor with its ResourceProfile ID
  val data = new ExecutorData(executorRef, executorAddress, hostname,
                              0, cores, logUrls, attributes,
                              resourcesInfo, resourceProfileId, ...)
  executorDataMap.put(executorId, data)
```

**Task Scheduling** (in TaskSchedulerImpl):
- Filters available executors by ResourceProfile ID
- Only schedules tasks on executors with matching ResourceProfile
- Respects locality preferences within ResourceProfile

#### 7.5 Complete Flow Example

Consider a Spark job with two stages:

**Stage 1: Data Loading** (CPU-intensive)
```scala
val rdd1 = sc.textFile("data.txt")
  .resourceProfile(cpuIntensiveProfile)  // 4 cores, 8GB memory
```

**Stage 2: ML Training** (GPU-intensive)
```scala
val rdd2 = rdd1.map(preprocess)
  .resourceProfile(gpuProfile)  // 2 cores, 32GB memory, 2 GPUs
```

**Execution Flow**:

1. **Job Submission**: User calls `rdd2.collect()`

2. **DAG Construction**: DAGScheduler creates two stages:
   - ShuffleMapStage for rdd1 with cpuIntensiveProfile
   - ResultStage for rdd2 with gpuProfile

3. **Stage 1 Execution**:
   - ExecutorAllocationManager requests executors with cpuIntensiveProfile
   - YarnAllocator requests YARN containers with 4 cores, 8GB memory
   - Tasks launch on cpuIntensiveProfile executors
   - Shuffle data written to disk

4. **Stage 2 Execution**:
   - ExecutorAllocationManager requests executors with gpuProfile
   - YarnAllocator requests YARN containers with 2 cores, 32GB memory, 2 GPUs
   - Tasks launch on gpuProfile executors
   - Tasks read shuffle data from stage 1 executors (via shuffle service)

5. **Cleanup**:
   - After stage 2 completes, ExecutorAllocationManager may remove idle executors
   - Stage 1 executors with cpuIntensiveProfile can be removed
   - Stage 2 executors with gpuProfile can be removed

This demonstrates seamless transition between stages with different resource requirements!

---

## Code References

### ExternalClusterManager Interface
- **Interface Definition**: `/core/src/main/scala/org/apache/spark/scheduler/ExternalClusterManager.scala:25-62`
- **YarnClusterManager**: `/resource-managers/yarn/src/main/scala/org/apache/spark/scheduler/cluster/YarnClusterManager.scala:26-56`
- **KubernetesClusterManager**: `/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/scheduler/cluster/k8s/KubernetesClusterManager.scala:35-199`

### ResourceProfile System
- **ResourceProfile Class**: `/core/src/main/scala/org/apache/spark/resource/ResourceProfile.scala:50-285`
- **TaskResourceProfile**: `/core/src/main/scala/org/apache/spark/resource/ResourceProfile.scala:298-324`
- **ResourceProfile Object**: `/core/src/main/scala/org/apache/spark/resource/ResourceProfile.scala:326-570`
- **ResourceProfileManager**: `/core/src/main/scala/org/apache/spark/resource/ResourceProfileManager.scala:40-178`
- **ResourceProfileBuilder**: `/core/src/main/scala/org/apache/spark/resource/ResourceProfileBuilder.scala`

### Dynamic Allocation
- **ExecutorAllocationManager**: `/core/src/main/scala/org/apache/spark/ExecutorAllocationManager.scala:102-300`
- **ExecutorAllocationClient**: Interface implemented by scheduler backends
- **ExecutorMonitor**: `/core/src/main/scala/org/apache/spark/scheduler/dynalloc/ExecutorMonitor.scala`

### YARN Implementation
- **YarnSchedulerBackend**: `/resource-managers/yarn/src/main/scala/org/apache/spark/scheduler/cluster/YarnSchedulerBackend.scala:46-300`
- **YarnAllocator**: `/resource-managers/yarn/src/main/scala/org/apache/spark/deploy/yarn/YarnAllocator.scala:67-300`
- **YarnShuffleService**: `/common/network-yarn/src/main/java/org/apache/spark/network/yarn/YarnShuffleService.java:101-300`
- **ApplicationMaster**: `/resource-managers/yarn/src/main/scala/org/apache/spark/deploy/yarn/ApplicationMaster.scala`

### Kubernetes Implementation
- **KubernetesClusterSchedulerBackend**: `/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/scheduler/cluster/k8s/KubernetesClusterSchedulerBackend.scala:46-350`
- **ExecutorPodsAllocator**: `/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/scheduler/cluster/k8s/ExecutorPodsAllocator.scala:41-300`
- **AbstractPodsAllocator**: `/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/scheduler/cluster/k8s/AbstractPodsAllocator.scala`
- **ExecutorPodsLifecycleManager**: `/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/scheduler/cluster/k8s/ExecutorPodsLifecycleManager.scala`
- **ExecutorPodsSnapshotsStore**: `/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/scheduler/cluster/k8s/ExecutorPodsSnapshotsStore.scala`

### Shuffle Services
- **ExternalShuffleService**: `/core/src/main/scala/org/apache/spark/deploy/ExternalShuffleService.scala:44-148`
- **YarnShuffleService**: `/common/network-yarn/src/main/java/org/apache/spark/network/yarn/YarnShuffleService.java:101-500`
- **ExternalBlockHandler**: `/common/network-shuffle/src/main/java/org/apache/spark/network/shuffle/ExternalBlockHandler.java`
- **MergedShuffleFileManager**: `/common/network-shuffle/src/main/java/org/apache/spark/network/shuffle/MergedShuffleFileManager.java`

### Decommissioning
- **BlockManagerDecommissioner**: `/core/src/main/scala/org/apache/spark/storage/BlockManagerDecommissioner.scala:39-250`
- **ExecutorDecommissionInfo**: `/core/src/main/scala/org/apache/spark/scheduler/ExecutorDecommissionInfo.scala`
- **FallbackStorage**: `/core/src/main/scala/org/apache/spark/storage/FallbackStorage.scala`

### DAGScheduler and Stage Scheduling
- **DAGScheduler**: `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala:124-800`
- **getShuffleDependenciesAndResourceProfiles**: `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala:716+`
- **mergeResourceProfilesForStage**: `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala:583-615`
- **mergeResourceProfiles**: `/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala:621-641`
- **Stage**: `/core/src/main/scala/org/apache/spark/scheduler/Stage.scala`

### Scheduler Backend
- **CoarseGrainedSchedulerBackend**: `/core/src/main/scala/org/apache/spark/scheduler/cluster/CoarseGrainedSchedulerBackend.scala:58-350`
- **TaskSchedulerImpl**: `/core/src/main/scala/org/apache/spark/scheduler/TaskSchedulerImpl.scala`
- **SchedulerBackend**: `/core/src/main/scala/org/apache/spark/scheduler/SchedulerBackend.scala`

### Python/R Resource Handling
- **Python Config**: `/core/src/main/scala/org/apache/spark/internal/config/Python.scala`
- **PythonRunner**: `/core/src/main/scala/org/apache/spark/api/python/PythonRunner.scala`
- **getResourcesForClusterManager**: `/core/src/main/scala/org/apache/spark/resource/ResourceProfile.scala:513-566`

---

## Architecture Diagrams

### Diagram 1: ExternalClusterManager Architecture

```mermaid
graph TB
    SC[SparkContext] -->|1. Create| TCM[TaskScheduler/ClusterManager]
    SC -->|2. Detect Master URL| CM_SELECT{Master URL?}

    CM_SELECT -->|yarn| YCM[YarnClusterManager]
    CM_SELECT -->|k8s://| KCM[KubernetesClusterManager]
    CM_SELECT -->|spark://| SACM[Standalone Implicit]

    YCM -->|createTaskScheduler| YTS[YarnScheduler/<br/>YarnClusterScheduler]
    YCM -->|createSchedulerBackend| YSB[YarnSchedulerBackend]

    KCM -->|createTaskScheduler| KTS[TaskSchedulerImpl]
    KCM -->|createSchedulerBackend| KSB[KubernetesClusterSchedulerBackend]

    SACM -->|creates| STS[TaskSchedulerImpl]
    SACM -->|creates| SSB[StandaloneSchedulerBackend]

    YSB -->|manages| YALLOC[YarnAllocator]
    YALLOC -->|requests| YRM[YARN ResourceManager]

    KSB -->|manages| KPOD[ExecutorPodsAllocator]
    KPOD -->|requests| KAPI[Kubernetes API]

    SSB -->|requests| MASTER[Standalone Master]
    MASTER -->|launches| WORKER[Workers]

    style CM_SELECT fill:#f9f,stroke:#333,stroke-width:2px
    style YCM fill:#bbf,stroke:#333,stroke-width:2px
    style KCM fill:#bfb,stroke:#333,stroke-width:2px
    style SACM fill:#fbb,stroke:#333,stroke-width:2px
```

### Diagram 2: ResourceProfile Stage-Level Scheduling Flow

```mermaid
sequenceDiagram
    participant User
    participant RDD
    participant DAGScheduler
    participant RPManager as ResourceProfileManager
    participant EAM as ExecutorAllocationManager
    participant Backend as SchedulerBackend
    participant CM as Cluster Manager

    User->>RDD: rdd.withResourceProfile(rp)
    RDD->>RDD: Store ResourceProfile

    User->>RDD: rdd.collect()
    RDD->>DAGScheduler: submitJob()

    DAGScheduler->>DAGScheduler: getShuffleDependenciesAndResourceProfiles(rdd)
    Note over DAGScheduler: Traverse RDD DAG<br/>Collect all ResourceProfiles

    DAGScheduler->>DAGScheduler: mergeResourceProfilesForStage(profiles)
    alt Multiple Profiles
        DAGScheduler->>DAGScheduler: mergeResourceProfiles()
        Note over DAGScheduler: Take max of each resource
    end

    DAGScheduler->>RPManager: addResourceProfile(mergedProfile)
    RPManager->>RPManager: Validate profile for cluster manager

    DAGScheduler->>DAGScheduler: createStage(rdd, resourceProfile)
    DAGScheduler->>DAGScheduler: submitMissingTasks(stage)

    DAGScheduler->>EAM: Request executors for ResourceProfile
    EAM->>Backend: doRequestTotalExecutors(rpId -> count)

    Backend->>CM: Request containers/pods with resources
    Note over CM: CPU, Memory, GPU, etc.<br/>from ResourceProfile

    CM-->>Backend: Allocate executors
    Backend-->>EAM: Executors registered

    EAM->>DAGScheduler: Executors available
    DAGScheduler->>Backend: Launch tasks on matching executors

    Note over Backend: Only schedule tasks on executors<br/>with matching ResourceProfile ID
```

### Diagram 3: Dynamic Allocation Per-ResourceProfile

```mermaid
graph TB
    subgraph "ExecutorAllocationManager"
        SCHEDULE[Periodic Schedule Loop] -->|Check each RP| RP1_CHECK{ResourceProfile 1<br/>Needs Executors?}
        SCHEDULE -->|Check each RP| RP2_CHECK{ResourceProfile 2<br/>Needs Executors?}

        RP1_CHECK -->|Yes, pending tasks| RP1_ADD[Add executors for RP1]
        RP1_CHECK -->|No| RP1_REMOVE{Idle executors?}
        RP1_REMOVE -->|Yes| RP1_KILL[Remove idle executors]

        RP2_CHECK -->|Yes, pending tasks| RP2_ADD[Add executors for RP2]
        RP2_CHECK -->|No| RP2_REMOVE{Idle executors?}
        RP2_REMOVE -->|Yes| RP2_KILL[Remove idle executors]
    end

    subgraph "State Tracking"
        RP1_ADD -->|Update| TARGET1[targetNumExecutorsPerRPId[RP1]]
        RP2_ADD -->|Update| TARGET2[targetNumExecutorsPerRPId[RP2]]
        RP1_KILL -->|Update| TARGET1
        RP2_KILL -->|Update| TARGET2
    end

    subgraph "Scheduler Backend"
        TARGET1 -->|Request| BACKEND[SchedulerBackend]
        TARGET2 -->|Request| BACKEND
        BACKEND -->|Cluster specific| CM[Cluster Manager]
    end

    subgraph "Executors"
        CM -->|Allocate| EXEC1_1[Executor 1<br/>RP1]
        CM -->|Allocate| EXEC1_2[Executor 2<br/>RP1]
        CM -->|Allocate| EXEC2_1[Executor 3<br/>RP2]
        CM -->|Allocate| EXEC2_2[Executor 4<br/>RP2]
    end

    EXEC1_1 -->|Status| BACKEND
    EXEC1_2 -->|Status| BACKEND
    EXEC2_1 -->|Status| BACKEND
    EXEC2_2 -->|Status| BACKEND

    style RP1_CHECK fill:#bbf,stroke:#333,stroke-width:2px
    style RP2_CHECK fill:#bfb,stroke:#333,stroke-width:2px
    style SCHEDULE fill:#f9f,stroke:#333,stroke-width:2px
```

### Diagram 4: Shuffle Service Architecture Comparison

```mermaid
graph TB
    subgraph "YARN Architecture"
        YEXEC1[Executor 1] -->|Write| YLOCAL1[Local Disk]
        YEXEC2[Executor 2] -->|Write| YLOCAL2[Local Disk]

        YLOCAL1 -->|Serve| YSS1[YarnShuffleService<br/>on NodeManager 1]
        YLOCAL2 -->|Serve| YSS2[YarnShuffleService<br/>on NodeManager 2]

        YSS1 -->|Fetch| YEXEC3[Executor 3<br/>Reduce Task]
        YSS2 -->|Fetch| YEXEC3

        YSS1 -.->|Persist state| YDB1[RocksDB/LevelDB]
        YSS2 -.->|Persist state| YDB2[RocksDB/LevelDB]

        YEXEC1 -.->|Can terminate| YEXEC1
        Note over YSS1,YSS2: External shuffle service<br/>survives executor termination
    end

    subgraph "Kubernetes Architecture"
        KEXEC1[Executor 1] -->|Write| KLOCAL1[Local Disk<br/>or PVC]
        KEXEC2[Executor 2] -->|Write| KLOCAL2[Local Disk<br/>or PVC]

        KEXEC1 -->|Direct Fetch| KEXEC3[Executor 3<br/>Reduce Task]
        KEXEC2 -->|Direct Fetch| KEXEC3

        KLOCAL1 -.->|Or migrate| KEXEC4[Other Executor]
        KLOCAL2 -.->|Or migrate| KEXEC4

        KLOCAL1 -.->|Or copy| FALLBACK[Fallback Storage<br/>HDFS/S3]

        Note over KEXEC1,KEXEC2: Shuffle tracking prevents<br/>premature termination
    end

    subgraph "Standalone Architecture"
        SEXEC1[Executor 1] -->|Write| SLOCAL1[Local Disk]
        SEXEC2[Executor 2] -->|Write| SLOCAL2[Local Disk]

        SLOCAL1 -->|Serve| SESS1[ExternalShuffleService<br/>on Worker 1]
        SLOCAL2 -->|Serve| SESS2[ExternalShuffleService<br/>on Worker 2]

        SESS1 -->|Fetch| SEXEC3[Executor 3<br/>Reduce Task]
        SESS2 -->|Fetch| SEXEC3

        Note over SESS1,SESS2: Similar to YARN but<br/>separate process model
    end

    style YSS1 fill:#bbf,stroke:#333,stroke-width:2px
    style YSS2 fill:#bbf,stroke:#333,stroke-width:2px
    style KEXEC3 fill:#bfb,stroke:#333,stroke-width:2px
    style SESS1 fill:#fbb,stroke:#333,stroke-width:2px
    style SESS2 fill:#fbb,stroke:#333,stroke-width:2px
```

### Diagram 5: Executor Decommissioning Flow

```mermaid
sequenceDiagram
    participant CM as Cluster Manager
    participant Backend as SchedulerBackend
    participant Executor
    participant BMD as BlockManagerDecommissioner
    participant BM as BlockManager
    participant Peer as Peer Executors
    participant Fallback as Fallback Storage

    CM->>Backend: Executor decommissioning signal
    Backend->>Executor: DecommissionExecutor message

    Executor->>BMD: Start decommissioning

    par Shuffle Block Migration
        BMD->>BMD: Discover shuffle blocks
        BMD->>BMD: Add to migration queue

        loop For each peer executor
            BMD->>Peer: Launch migration thread

            loop Until queue empty
                Peer->>BMD: Get next shuffle block
                BMD->>BM: Get block components
                BM->>Peer: Upload block

                alt Upload Success
                    Peer->>BMD: Mark migrated
                else Upload Failure
                    Peer->>BMD: Re-queue with retry count
                    alt Max retries exceeded
                        BMD->>Fallback: Copy to fallback storage
                    end
                end
            end
        end
    and RDD Cache Migration
        BMD->>BMD: Discover cached blocks

        loop For each cached block
            BMD->>BM: Replicate block
            BM->>Peer: Upload block

            alt Replication Success
                BM->>BMD: Mark migrated
            else Replication Failure
                BMD->>BMD: Retry after interval
            end
        end
    end

    BMD->>BMD: All blocks migrated
    BMD->>Executor: Decommissioning complete

    Executor->>Backend: Shutdown
    Backend->>CM: Executor terminated gracefully

    Note over CM,Fallback: Shuffle data and cache<br/>preserved for remaining tasks
```

### Diagram 6: Python/R Resource Propagation

```mermaid
graph TB
    subgraph "Configuration"
        CONF[spark.executor.pyspark.memory=2G] -->|Config| RP_BUILD[ResourceProfileBuilder]
        RP_BUILD -->|pysparkMemory| RP[ResourceProfile]
    end

    subgraph "RDD & DAG Layer"
        USER[User Code] -->|withResourceProfile| RDD[RDD]
        RDD -->|Store| RP
        RDD -->|submitJob| DAG[DAGScheduler]
    end

    subgraph "Stage Submission"
        DAG -->|getShuffleDependenciesAndResourceProfiles| STAGE[Stage]
        STAGE -->|Has| RP
        DAG -->|submitMissingTasks| SUBMIT[Task Submission]
        SUBMIT -->|Set task property| TASK_PROP[PYSPARK_MEMORY_LOCAL_PROPERTY]
    end

    subgraph "Executor Request"
        DAG -->|Request executors| EAM[ExecutorAllocationManager]
        EAM -->|doRequestTotalExecutors| BACKEND[SchedulerBackend]
        BACKEND -->|getResourcesForClusterManager| RES_CALC[Resource Calculator]

        RES_CALC -->|Extract| PYMEM[pysparkMemoryMiB]
        RES_CALC -->|Check| IS_PY{isPythonApp?}
        IS_PY -->|Yes| TOTAL[totalMemMiB =<br/>executorMem + overhead +<br/>offheap + pysparkMem]
        IS_PY -->|No| TOTAL_NO_PY[totalMemMiB =<br/>executorMem + overhead +<br/>offheap]
    end

    subgraph "Cluster Manager Layer"
        TOTAL -->|YARN| YARN_REQ[YARN Container Request<br/>with total memory]
        TOTAL -->|K8s| K8S_REQ[K8s Pod Request<br/>with total memory]
        TOTAL -->|Standalone| SA_REQ[Standalone Executor<br/>with total memory]
    end

    subgraph "Runtime Execution"
        YARN_REQ -->|Launch| EXEC[Executor JVM]
        K8S_REQ -->|Launch| EXEC
        SA_REQ -->|Launch| EXEC

        EXEC -->|Read task property| TASK_PROP
        EXEC -->|Launch with memory| PY_WORKER[Python Worker Process]
        PY_WORKER -->|Uses| PY_MEM_ACTUAL[2GB Memory]
    end

    style RP fill:#f9f,stroke:#333,stroke-width:2px
    style PYMEM fill:#bbf,stroke:#333,stroke-width:2px
    style IS_PY fill:#bfb,stroke:#333,stroke-width:2px
    style PY_WORKER fill:#fbb,stroke:#333,stroke-width:2px
```

---

## Conclusion

Well now, sugar, that's a comprehensive look at Apache Spark's resource management and scheduling architecture! As sure as there's a sermon on Sunday, this system is beautifully designed with proper separation of concerns and elegant abstractions.

The ExternalClusterManager interface provides a clean plugin architecture for different cluster managers, while the ResourceProfile system enables fine-grained resource control at the stage level. Dynamic allocation works seamlessly per ResourceProfile across all cluster managers, and shuffle services ensure data availability through different strategies appropriate to each environment.

The executor decommissioning system demonstrates graceful handling of executor termination with comprehensive block migration strategies. Python and R workloads receive special memory handling that propagates correctly through the entire system stack. And stage-level scheduling with ResourceProfiles allows jobs to adapt their resource requirements as they progress through different computational phases.

Now THAT's what I'm talking about! This architecture is testimonial-worthy, showing how a well-designed system can handle complex distributed resource management while maintaining flexibility and efficiency across diverse cluster managers.

Praise be to the Apache Spark developers who crafted this beautiful system! Won't He do it!
