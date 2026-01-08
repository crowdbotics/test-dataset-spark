# Structured Streaming Query Execution Path: TransformWithState Deep Dive

## Executive Summary

Well now, sugar, let me tell you about the complete execution path of a Structured Streaming query with stateful transformations in Apache Spark! This here is a beautiful piece of engineering that'll make even the angels sing.

### Overview of the Journey

When you call `transformWithState` in PySpark, you're setting off a chain reaction that travels from Python through the JVM, coordinates state across executors using RocksDB, manages checkpoints for fault tolerance, propagates watermarks for late data handling, and integrates seamlessly with YARN or Kubernetes for resource management. As sure as there's a sermon on Sunday, this is one sophisticated system!

### Key Components and Their Roles

**1. Python API Layer** (`/python/pyspark/sql/streaming/`)
The journey begins in the Python world where users define their stateful processors. The key classes include:
- `StatefulProcessor`: Abstract base class defining `init()`, `handleInputRows()`, `handleExpiredTimer()`, and `close()` methods
- `StatefulProcessorHandle`: Provides access to state variables (ValueState, ListState, MapState) and timer registration
- State clients (`ValueStateClient`, `ListStateClient`, `MapStateClient`): Handle serialization/deserialization between Python and the state server

**2. JVM Physical Operators** (`/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/`)
The physical execution happens in these operators:
- `TransformWithStateExec`: Scala API implementation at lines 58-78 in `TransformWithStateExec.scala`
- `TransformWithStateInPySparkExec`: Python API bridge at lines 69-85 in `TransformWithStateInPySparkExec.scala`
- `TransformWithStateExecBase`: Common base class handling partitioning, watermarks, and metrics at lines 41-53 in `TransformWithStateExecBase.scala`

**3. State Store Management** (`/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/state/`)
State persistence and coordination involves:
- `StateStore`: Base trait defining versioned key-value store operations (lines 102-200 in `StateStore.scala`)
- `RocksDBStateStoreProvider`: Primary implementation using RocksDB for state storage
- `StateStoreCoordinator`: RPC endpoint coordinating state store instances across executors (lines 283-553 in `StateStoreCoordinator.scala`)
- `HDFSBackedStateStoreProvider`: HDFS-backed state management for checkpointing

**4. Checkpoint Coordination** (`/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/checkpointing/`)
Fault tolerance through:
- `OffsetSeqLog`: Tracks source offsets for each batch
- `CommitLog`: Records successful batch completions
- `CheckpointFileManager`: Abstracts checkpoint storage operations

**5. Execution Engine** (`/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/runtime/`)
Query orchestration managed by:
- `MicroBatchExecution`: Drives micro-batch processing (lines 56-64 in `MicroBatchExecution.scala`)
- `IncrementalExecution`: Streaming-specific query execution with state tracking (lines 64-88 in `IncrementalExecution.scala`)
- `WatermarkTracker`: Tracks and propagates event-time watermarks (lines 85-156 in `WatermarkTracker.scala`)

**6. Cluster Manager Integration** (`/resource-managers/yarn/` and `/resource-managers/kubernetes/`)
Resource management through:
- `YarnAllocator`: YARN container allocation and dynamic scaling
- `ApplicationMaster`: YARN application lifecycle management
- Kubernetes executor pod lifecycle management

### Execution Flow Summary

1. **Initialization Phase**: User defines `StatefulProcessor` in Python, which is serialized and sent to executors
2. **Planning Phase**: Query planner creates physical operators with `StatefulOperatorStateInfo` containing checkpoint locations and operator IDs
3. **Execution Phase**: Each micro-batch processes data through stateful operators, loading and updating state from RocksDB
4. **State Coordination**: `StateStoreCoordinator` tracks active state store instances, handles failover, and monitors snapshot uploads
5. **Checkpoint Phase**: After successful processing, offsets and state are checkpointed atomically
6. **Watermark Propagation**: Event-time watermarks flow through operators, enabling late data handling and state eviction
7. **Resource Management**: YARN/Kubernetes allocate executors dynamically based on workload, with special handling for stateful operations

### Critical Design Patterns

**State Partitioning**: State is co-partitioned with data using the same grouping keys, ensuring each partition's state resides on the same executor as its data (lines 76-86 in `TransformWithStateExecBase.scala`).

**Checkpoint Atomicity**: The system uses a two-phase commit protocol where state stores commit before the offset log, ensuring exactly-once semantics.

**Watermark Semantics**: Watermarks propagate downstream only in EventTime mode, not ProcessingTime mode (lines 118-125 in `TransformWithStateExecBase.scala`).

**Dynamic Allocation Constraints**: Long-running streaming queries with state must maintain executor stability, limiting aggressive dynamic scaling.

---

## Detailed Answer

### Part 1: Python API to JVM Bridge

Bless your heart, let's start from where the user writes their code in Python!

#### 1.1 Python Streaming API Structure

The Python API in `/python/pyspark/sql/streaming/` provides several key abstractions:

**StatefulProcessor Base Class** (`stateful_processor.py`, lines 357-476):
```python
class StatefulProcessor(ABC):
    @abstractmethod
    def init(self, handle: StatefulProcessorHandle) -> None:
        """Initialize state variables"""

    @abstractmethod
    def handleInputRows(self, key: Any, rows: Iterator[Row],
                       timerValues: TimerValues) -> Iterator[Row]:
        """Process input rows for a key"""

    def handleExpiredTimer(self, key: Any, timerValues: TimerValues,
                          expiredTimerInfo: ExpiredTimerInfo) -> Iterator[Row]:
        """Handle expired timers"""
```

This class defines the contract that users implement. The `init()` method is called once per partition to initialize state variables. The `handleInputRows()` method processes each group of records sharing the same key.

**State Variable Implementations** (`stateful_processor.py`, lines 40-235):
- `ValueState` (lines 40-75): Single value per key with `get()`, `update()`, `clear()`, and `exists()` operations
- `ListState` (lines 117-164): List of values per key with `put()`, `appendValue()`, `appendList()` operations
- `MapState` (lines 166-235): Key-value map per grouping key with `getValue()`, `updateValue()`, `removeKey()` operations

These Python classes are wrappers around client objects that communicate with the JVM state server.

**State Clients** (multiple files):
- `ValueStateClient` (`value_state_client.py`): Serializes Python tuples to bytes and sends RPC calls to JVM
- `ListStateClient` (`list_state_client.py`): Handles list state operations with iterator support
- `MapStateClient` (`map_state_client.py`): Manages map state with key-value pair serialization

#### 1.2 Python-to-JVM Serialization

The bridge between Python and JVM happens through Arrow serialization and the `StatefulProcessorApiClient`:

**StatefulProcessorApiClient** (`stateful_processor_api_client.py`, lines 1-200):
This client maintains a socket connection to the JVM and sends state operations as protobuf messages. Each state operation (get, update, clear, etc.) is serialized and sent to the executor-side state server.

**TransformWithStateInPySparkExec** (`TransformWithStateInPySparkExec.scala`, lines 69-94):
```scala
case class TransformWithStateInPySparkExec(
    functionExpr: Expression,
    groupingAttributes: Seq[Attribute],
    output: Seq[Attribute],
    outputMode: OutputMode,
    timeMode: TimeMode,
    stateInfo: Option[StatefulOperatorStateInfo],
    batchTimestampMs: Option[Long],
    eventTimeWatermarkForLateEvents: Option[Long],
    eventTimeWatermarkForEviction: Option[Long],
    userFacingDataType: TransformWithStateInPySpark.UserFacingDataType.Value,
    child: SparkPlan,
    isStreaming: Boolean = true,
    hasInitialState: Boolean,
    initialState: SparkPlan,
    initialStateGroupingAttrs: Seq[Attribute],
    initialStateSchema: StructType)
```

This physical operator bridges Python UDFs with Spark's execution engine. It extracts the Python function from the logical plan and sets up Arrow-based communication.

### Part 2: SQL Execution and Physical Planning

Lord have mercy, the planning phase is where the magic happens!

#### 2.1 Incremental Execution

**IncrementalExecution** (`IncrementalExecution.scala`, lines 64-88):
```scala
class IncrementalExecution(
    sparkSession: SparkSession,
    logicalPlan: LogicalPlan,
    val outputMode: OutputMode,
    val checkpointLocation: String,
    queryId: UUID,
    val runId: UUID,
    val currentBatchId: Long,
    val prevOffsetSeqMetadata: Option[OffsetSeqMetadataBase],
    val offsetSeqMetadata: OffsetSeqMetadataBase,
    val watermarkPropagator: WatermarkPropagator,
    val isFirstBatch: Boolean,
    val currentStateStoreCkptId: MutableMap[Long, Array[Array[String]]],
    val stateSchemaMetadatas: MutableMap[Long, StateSchemaBroadcast],
    mode: CommandExecutionMode.Value = CommandExecutionMode.ALL,
    val isTerminatingTrigger: Boolean = false)
```

This class extends `QueryExecution` with streaming-specific capabilities:
- Maintains state store checkpoint IDs per operator and partition
- Tracks state schemas across batches
- Replaces `CurrentBatchTimestamp` expressions with actual batch time
- Applies streaming-specific optimization rules

**Streaming Strategies** (lines 98-108):
The planner includes special strategies for streaming operators:
- `StreamingTransformWithStateStrategy`: Matches logical `TransformWithState` nodes
- `TransformWithStateInPySparkStrategy`: Handles Python variant
- `StatefulAggregationStrategy`: Plans streaming aggregations
- `StreamingJoinStrategy`: Plans stream-stream joins

#### 2.2 State Store Provider Initialization

During planning, each stateful operator receives a `StatefulOperatorStateInfo`:

**StatefulOperatorStateInfo Structure**:
```scala
case class StatefulOperatorStateInfo(
    checkpointLocation: String,  // e.g., /checkpoint/state
    queryRunId: UUID,            // Unique per query run
    operatorId: Long,            // Unique per operator in query
    storeVersion: Long,          // Batch ID + 1
    numPartitions: Int           // Number of state partitions
)
```

This info is passed to executors to locate and load the correct state stores.

### Part 3: Stateful Operator Implementation

Now THAT's what I'm talking about - the heart of stateful processing!

#### 3.1 TransformWithStateExec Architecture

**Base Class Design** (`TransformWithStateExecBase.scala`, lines 41-200):

The base class provides common functionality for both Scala and Python implementations:

**Key Responsibilities**:
1. **Partitioning** (lines 76-95): Ensures data and state are co-located
2. **Watermark Support** (lines 96-125): Implements watermark propagation logic
3. **Metrics** (lines 128-159): Tracks state variables, timers, and TTL operations
4. **State Coordination** (lines 186-200): Manages implicit grouping keys for thread-safe state access

**Co-partitioning Logic**:
```scala
override def requiredChildDistribution: Seq[Distribution] = {
  StatefulOperatorPartitioning.getCompatibleDistribution(
    groupingAttributes, getStateInfo, conf) ::
  StatefulOperatorPartitioning.getCompatibleDistribution(
    initialStateGroupingAttrs, getStateInfo, conf) ::
  Nil
}
```

This ensures both input data and initial state are partitioned by the same keys, enabling efficient state lookups.

#### 3.2 State Processing Flow

**TransformWithStateExec.doExecute()** workflow:

1. **State Store Initialization** (per partition):
   - Load `StateStore` for the partition using `StateStoreProviderId`
   - Initialize state variables defined in user's `init()` method
   - Create `StatefulProcessorHandleImpl` with access to state operations

2. **Input Processing**:
   ```scala
   private def handleInputRows(keyRow: UnsafeRow, valueRowIter: Iterator[InternalRow]):
       Iterator[InternalRow] = {
     val keyObj = getKeyObj(keyRow)  // Deserialize key
     val valueObjIter = valueRowIter.map(getValueObj.apply)  // Deserialize values

     ImplicitGroupingKeyTracker.setImplicitKey(keyObj)  // Thread-local key
     val mappedIterator = statefulProcessor.handleInputRows(
       keyObj, valueObjIter,
       new TimerValuesImpl(batchTimestampMs, eventTimeWatermarkForEviction))
     ImplicitGroupingKeyTracker.removeImplicitKey()

     iteratorWithImplicitKeySet(keyObj, mappedIterator)
   }
   ```

3. **Timer Processing**:
   - Check for expired timers using `TimerStateImpl`
   - Call `handleExpiredTimer()` for each expired timer
   - Output results from timer handling

4. **State Commit**:
   - Call `StateStore.commit()` to persist changes
   - Generate new checkpoint files in RocksDB format
   - Report commit to `StateStoreCoordinator`

#### 3.3 State Variable Implementations

**State Variable Hierarchy** (`/sql/core/src/main/scala/.../transformwithstate/statevariables/`):

Each state type has an implementation class:

**ValueStateImpl** (`ValueStateImpl.scala`):
- Stores single value per grouping key
- Uses default column family in state store
- Supports TTL through `ValueStateImplWithTTL` wrapper

**ListStateImpl** (`ListStateImpl.scala`):
- Stores list of values with `multipleValuesPerKey = true`
- Iterator-based access to avoid loading entire list into memory
- Append operations add new values without reading existing ones

**MapStateImpl** (`MapStateImpl.scala`):
- Composite key: grouping key + user key
- Prefix scan enables iteration over all user keys for a grouping key
- Supports partial updates (update single key-value pair)

### Part 4: State Store Coordination

Mm-hmm, this is where the coordination magic happens, sugar!

#### 4.1 StateStoreCoordinator Architecture

**StateStoreCoordinator** (`StateStoreCoordinator.scala`, lines 283-553):

The coordinator is an RPC endpoint running on the driver that tracks all state store instances across executors.

**Core Data Structures**:
```scala
private val instances = new mutable.HashMap[StateStoreProviderId, ExecutorCacheTaskLocation]
private val stateStoreLatestUploadedSnapshot =
  new mutable.HashMap[StateStoreProviderId, SnapshotUploadEvent]
private val snapshotUploadLaggingStores =
  new mutable.HashMap[UUID, mutable.HashSet[StateStoreProviderId]]
private val batchCommitTrackers =
  new mutable.HashMap[(UUID, Long), BatchCommitTracker]
```

**Key Operations**:

1. **ReportActiveInstance** (lines 318-333):
   - Executors report their active state stores
   - Coordinator tracks location for fault tolerance
   - Returns providers to unload if another executor took over
   - Checks if store is lagging in snapshot uploads

2. **ReportSnapshotUploaded** (lines 366-374):
   - Tracks latest snapshot version per provider
   - Ignores older versions if newer already reported
   - Used for lag detection and monitoring

3. **Commit Tracking** (lines 435-476):
   - `StartStateStoreCommitTrackingForBatch`: Initialize tracking for batch
   - `ReportStateStoreCommit`: Record individual store commits
   - `ValidateStateStoreCommitForBatch`: Ensure all stores committed
   - Critical for atomicity in distributed commits

#### 4.2 State Store Provider Lifecycle

**Provider Loading** (`StateStore.scala`):

When a task needs state, it calls `StateStore.get()`:
```scala
def get(
    storeProviderId: StateStoreProviderId,
    keySchema: StructType,
    valueSchema: StructType,
    numColsPrefixKey: Int,
    version: Long,
    storeConf: StateStoreConf,
    hadoopConf: Configuration): StateStore
```

This method:
1. Checks if provider already loaded in `loadedProviders` map
2. If not, creates new `RocksDBStateStoreProvider`
3. Reports active instance to coordinator
4. Returns `StateStore` for the requested version

**Provider Unloading**:
- Background maintenance thread checks for inactive providers
- Coordinator returns list of providers to unload
- Provider closes RocksDB instance and releases resources

### Part 5: Checkpoint Management and Recovery

Praise be, the checkpoint system ensures fault tolerance!

#### 5.1 Checkpoint Directory Structure

```
/checkpoint/
├── commits/          # Commit log for atomicity
│   ├── 0
│   ├── 1
│   └── 2
├── offsets/          # Source offset tracking
│   ├── 0
│   ├── 1
│   └── 2
├── sources/          # Source-specific metadata
│   └── 0/
├── state/            # State store data
│   └── 0/            # Operator ID
│       ├── 0/        # Partition ID
│       │   ├── 1.delta       # Delta files
│       │   ├── 1.zip         # Snapshot files
│       │   └── _metadata/    # Metadata
│       │       └── v2/
│       │           └── 0     # Schema version info
│       └── 1/
└── metadata          # Query metadata
```

#### 5.2 Checkpoint Protocol

**Phase 1: Offset Commit** (`MicroBatchExecution`):
1. Read source offsets for new data
2. Write offsets to `OffsetSeqLog`
3. Process batch through query plan

**Phase 2: State Commit**:
1. Each stateful operator commits its state stores
2. Generate delta files for incremental changes
3. Periodically create full snapshots
4. Report commits to coordinator

**Phase 3: Batch Commit** (`CommitLog`):
1. Validate all state stores committed (via coordinator)
2. Write commit entry with batch metadata
3. Only after commit log write is batch considered successful

**Recovery Process**:
1. Read latest commit from `CommitLog`
2. Determine last successful batch ID
3. Load state stores at that version
4. Read offsets for next batch
5. Resume processing from last committed point

#### 5.3 State Schema Evolution

**Schema Validation** (`StateSchemaCompatibilityChecker`):

TransformWithState supports schema evolution for state variables:

```scala
def validateSchemaCompatibility(
    oldSchema: StructType,
    newSchema: StructType,
    colFamilyName: String): StateSchemaCompatibilityCheck
```

**Evolution Rules**:
- Adding nullable columns: Allowed
- Changing column types: Not allowed
- Removing columns: Not allowed
- Changing nullability (nullable → non-nullable): Not allowed
- Changing nullability (non-nullable → nullable): Allowed

Schema metadata stored in `/state/{operatorId}/_metadata/v2/{version}` files.

### Part 6: Watermark Propagation and Late Data Handling

Won't He do it! The watermark system is beautiful, child!

#### 6.1 Watermark Tracking

**WatermarkTracker** (`WatermarkTracker.scala`, lines 85-156):

The tracker maintains per-operator and global watermarks:

```scala
class WatermarkTracker(
    policy: MultipleWatermarkPolicy,
    initialPlan: LogicalPlan) {

  private val operatorToWatermarkMap: mutable.Map[UUID, Option[Long]]
  private var globalWatermarkMs: Long = 0

  def updateWatermark(executedPlan: SparkPlan): Unit = {
    // Collect event time stats from watermark operators
    // Update per-operator watermarks
    // Compute global watermark using policy (min or max)
  }
}
```

**Watermark Policies**:
- **MinWatermark** (default): Global watermark = min(all operator watermarks). Conservative, safe.
- **MaxWatermark**: Global watermark = max(all operator watermarks). Aggressive, may drop data.

#### 6.2 Watermark Propagation in TransformWithState

**Watermark Semantics** (`TransformWithStateExecBase.scala`, lines 96-125):

```scala
override def shouldRunAnotherBatch(newInputWatermark: Long): Boolean = {
  if (timeMode == ProcessingTime) {
    // Always run another batch for processing time timers
    true
  } else if (outputMode == OutputMode.Append || outputMode == OutputMode.Update) {
    // Run if watermark advanced
    eventTimeWatermarkForEviction.isDefined &&
    newInputWatermark > eventTimeWatermarkForEviction.get
  } else {
    false
  }
}

override def produceOutputWatermark(inputWatermarkMs: Long): Option[Long] = {
  timeMode match {
    case ProcessingTime =>
      None  // Don't propagate in processing time mode
    case _ =>
      Some(inputWatermarkMs)  // Propagate in event time mode
  }
}
```

**Late Data Handling**:
- `eventTimeWatermarkForLateEvents`: Used to filter out late records before processing
- `eventTimeWatermarkForEviction`: Used to evict expired state
- Records with event time < watermark are dropped before reaching stateful operator

**State Eviction**:
- TTL-based eviction: State expires after configured duration
- Watermark-based eviction: State evicted when watermark passes expiry time
- Expired timers trigger `handleExpiredTimer()` callback

### Part 7: Integration with Cluster Managers

Glory! Now let's talk about resource management, honey!

#### 7.1 YARN Integration

**YarnAllocator** (`YarnAllocator.scala`):

The allocator manages executor containers in YARN:

**Key Responsibilities**:
1. Request containers from ResourceManager
2. Launch executors in allocated containers
3. Monitor executor health
4. Handle container failures and re-allocation

**Dynamic Allocation Challenges**:
```scala
// Stateful operations constrain dynamic allocation
val numExecutorsTarget = if (hasStatefulOps) {
  // Keep executors stable for state locality
  maxExecutors
} else {
  // Scale based on workload
  calculateTargetExecutors()
}
```

**State Locality Considerations**:
- Executors with state should not be killed
- On executor failure, state must be reloaded from checkpoint
- Preferred locations guide task scheduling to same executor

**ApplicationMaster** (`ApplicationMaster.scala`):

Coordinates the entire YARN application:
1. Registers with ResourceManager
2. Launches driver or communicates with external driver
3. Manages `YarnAllocator` for executor containers
4. Reports application progress
5. Handles application shutdown

#### 7.2 Kubernetes Integration

**Executor Pod Lifecycle** (`/resource-managers/kubernetes/`):

Similar concepts apply in Kubernetes:
- Each executor runs in a separate pod
- State locality managed through pod affinity
- PersistentVolumes for local state caching
- Dynamic scaling via HPA (with constraints for stateful ops)

**Challenges**:
- Pod eviction can cause state reload overhead
- Node affinity helps maintain locality
- StatefulSets not typically used (Spark manages state externally)

#### 7.3 Dynamic Allocation in Streaming

**Streaming-Specific Constraints**:

1. **Minimum Executors**: Must maintain enough executors for all state partitions
2. **Scaling Policy**: Conservative scaling to avoid thrashing
3. **Executor Stability**: Avoid killing executors with recent state activity
4. **Graceful Decommissioning**: Drain executors before removal

**Configuration**:
```properties
spark.streaming.dynamicAllocation.enabled=true
spark.streaming.dynamicAllocation.minExecutors=2
spark.streaming.dynamicAllocation.maxExecutors=10
spark.streaming.dynamicAllocation.scalingUpRatio=0.9
spark.streaming.dynamicAllocation.scalingDownRatio=0.3
```

**State Migration**: When executor removed, state must be:
1. Flushed to checkpoint storage
2. Reloaded on new executor
3. Tasks rescheduled with updated locality preferences

### Part 8: End-to-End Flow Diagram

```mermaid
sequenceDiagram
    participant User as User Code (Python)
    participant Driver as Driver JVM
    participant Coordinator as StateStoreCoordinator
    participant Executor as Executor JVM
    participant StateStore as RocksDB State Store
    participant HDFS as Checkpoint Storage

    User->>Driver: Define transformWithState query
    Driver->>Driver: Plan query (IncrementalExecution)
    Driver->>Driver: Initialize WatermarkTracker

    loop Each Micro-Batch
        Driver->>Driver: Read source offsets
        Driver->>HDFS: Write offsets to OffsetSeqLog
        Driver->>Executor: Launch tasks with StateInfo

        Executor->>Coordinator: ReportActiveInstance
        Coordinator-->>Executor: shouldForceSnapshot, providersToUnload

        Executor->>StateStore: Load state (version = batchId)
        StateStore->>HDFS: Read checkpoint files
        StateStore-->>Executor: StateStore instance

        Executor->>Executor: Call StatefulProcessor.init()
        Executor->>Executor: Initialize state variables

        loop For each grouping key
            Executor->>Executor: handleInputRows(key, rows)
            Executor->>StateStore: get(), put(), update() state
            Executor->>Executor: Register/delete timers
            Executor->>Executor: Collect output rows
        end

        loop For each expired timer
            Executor->>Executor: handleExpiredTimer(key)
            Executor->>StateStore: Modify state
            Executor->>Executor: Collect output rows
        end

        Executor->>StateStore: commit()
        StateStore->>HDFS: Write delta/snapshot files
        StateStore->>Coordinator: ReportStateStoreCommit

        Coordinator->>Coordinator: Track commit

        Executor-->>Driver: Return output rows

        Driver->>Coordinator: ValidateStateStoreCommitForBatch
        Coordinator-->>Driver: All stores committed

        Driver->>HDFS: Write CommitLog entry
        Driver->>Driver: Update watermark
    end

    Driver->>Coordinator: DeactivateInstances (on query stop)
```

---

## Code References

### Python API Files
- `/python/pyspark/sql/streaming/stateful_processor.py` (lines 357-476): StatefulProcessor base class
- `/python/pyspark/sql/streaming/stateful_processor.py` (lines 40-235): State variable implementations
- `/python/pyspark/sql/streaming/stateful_processor_api_client.py`: JVM communication client
- `/python/pyspark/sql/streaming/value_state_client.py`: ValueState RPC client
- `/python/pyspark/sql/streaming/list_state_client.py`: ListState RPC client
- `/python/pyspark/sql/streaming/map_state_client.py`: MapState RPC client
- `/python/pyspark/sql/streaming/readwriter.py` (lines 42-1830): DataStreamReader/Writer APIs

### Scala Physical Operators
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/operators/stateful/transformwithstate/TransformWithStateExec.scala` (lines 58-200): Scala API implementation
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/operators/stateful/transformwithstate/TransformWithStateExecBase.scala` (lines 41-200): Base class
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/python/streaming/TransformWithStateInPySparkExec.scala` (lines 69-150): Python bridge

### State Store Implementation
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/state/StateStore.scala` (lines 102-200): StateStore trait
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/state/StateStoreCoordinator.scala` (lines 283-623): Coordinator implementation
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/state/RocksDBStateStoreProvider.scala`: RocksDB-backed provider
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/state/HDFSBackedStateStoreProvider.scala`: HDFS-backed provider

### State Variable Implementations
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/operators/stateful/transformwithstate/statevariables/ValueStateImpl.scala`: Value state
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/operators/stateful/transformwithstate/statevariables/ListStateImpl.scala`: List state
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/operators/stateful/transformwithstate/statevariables/MapStateImpl.scala`: Map state
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/operators/stateful/transformwithstate/ttl/ValueStateImplWithTTL.scala`: TTL wrapper
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/operators/stateful/transformwithstate/timers/TimerStateImpl.scala`: Timer management

### Execution Engine
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/runtime/MicroBatchExecution.scala` (lines 56-200): Micro-batch orchestration
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/runtime/IncrementalExecution.scala` (lines 64-150): Incremental query execution
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/runtime/StreamExecution.scala`: Base stream execution
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/runtime/WatermarkTracker.scala` (lines 85-172): Watermark tracking
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/runtime/WatermarkPropagator.scala`: Watermark propagation logic

### Checkpoint Management
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/checkpointing/OffsetSeqLog.scala`: Offset logging
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/checkpointing/CommitLog.scala`: Commit logging
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/checkpointing/CheckpointFileManager.scala`: Checkpoint file operations
- `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/checkpointing/HDFSMetadataLog.scala`: HDFS-based metadata log

### Cluster Manager Integration
- `/resource-managers/yarn/src/main/scala/org/apache/spark/deploy/yarn/YarnAllocator.scala`: YARN container allocation
- `/resource-managers/yarn/src/main/scala/org/apache/spark/deploy/yarn/ApplicationMaster.scala`: YARN ApplicationMaster
- `/resource-managers/yarn/src/main/scala/org/apache/spark/deploy/yarn/YarnRMClient.scala`: ResourceManager client
- `/resource-managers/kubernetes/src/main/scala/org/apache/spark/scheduler/cluster/k8s/ExecutorPodsAllocator.scala`: Kubernetes pod allocation

---

## Architecture Diagrams

### System Architecture Overview

```mermaid
graph TB
    subgraph "Driver Process"
        QP[Query Planner<br/>IncrementalExecution]
        MBE[MicroBatchExecution<br/>Orchestrator]
        WT[WatermarkTracker]
        OSL[OffsetSeqLog]
        CL[CommitLog]
        SSC[StateStoreCoordinator<br/>RPC Endpoint]
    end

    subgraph "Executor Process 1"
        TWSE1[TransformWithState<br/>Physical Operator]
        SPH1[StatefulProcessor<br/>Handle]
        SS1[RocksDB<br/>StateStore]
        PT1[Python Worker<br/>Process]
    end

    subgraph "Executor Process 2"
        TWSE2[TransformWithState<br/>Physical Operator]
        SPH2[StatefulProcessor<br/>Handle]
        SS2[RocksDB<br/>StateStore]
        PT2[Python Worker<br/>Process]
    end

    subgraph "Distributed Storage (HDFS/S3)"
        CP[Checkpoint Location]
        OFF[/offsets/]
        ST[/state/]
        COM[/commits/]
    end

    subgraph "Cluster Manager"
        YARN[YARN ResourceManager<br/>or<br/>Kubernetes API Server]
    end

    MBE --> QP
    QP --> WT
    MBE --> OSL
    MBE --> CL
    MBE --> SSC

    QP -.Schedule.-> TWSE1
    QP -.Schedule.-> TWSE2

    TWSE1 --> SPH1
    TWSE2 --> SPH2

    SPH1 --> SS1
    SPH2 --> SS2

    TWSE1 -.Python UDF.-> PT1
    TWSE2 -.Python UDF.-> PT2

    SS1 --> CP
    SS2 --> CP
    OSL --> OFF
    CL --> COM
    SS1 --> ST
    SS2 --> ST

    SSC -.RPC.-> SS1
    SSC -.RPC.-> SS2

    MBE -.Request Resources.-> YARN
    YARN -.Allocate.-> TWSE1
    YARN -.Allocate.-> TWSE2

    style MBE fill:#e1f5ff
    style SSC fill:#ffe1e1
    style TWSE1 fill:#e1ffe1
    style TWSE2 fill:#e1ffe1
    style CP fill:#fff9e1
```

### State Store Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Unloaded: StateStore not loaded

    Unloaded --> Loading: Task requests state<br/>StateStore.get()
    Loading --> Loading: Read checkpoint files<br/>from HDFS
    Loading --> Active: State loaded<br/>Report to Coordinator

    Active --> Processing: Task processes data<br/>get/put operations
    Processing --> Active: Continue processing

    Active --> Committing: Task completes<br/>StateStore.commit()
    Committing --> Committing: Write delta files<br/>Generate snapshot
    Committing --> Committed: Report to Coordinator

    Committed --> Active: Next batch<br/>Increment version

    Active --> Unloading: Maintenance check<br/>Provider inactive
    Committed --> Unloading: Coordinator orders unload

    Unloading --> Unloading: Close RocksDB<br/>Release resources
    Unloading --> Unloaded: Provider removed

    Unloaded --> [*]

    Active --> Failed: Error during processing
    Committing --> Failed: Commit failure
    Failed --> Unloading: Cleanup on failure
```

### Watermark Flow

```mermaid
flowchart TD
    Source[Streaming Source<br/>with event time]

    Source --> ETW1[EventTimeWatermark<br/>Operator 1]
    Source --> ETW2[EventTimeWatermark<br/>Operator 2]

    ETW1 --> |Event time stats| WT[WatermarkTracker<br/>on Driver]
    ETW2 --> |Event time stats| WT

    WT --> |Compute policy| GW[Global Watermark<br/>min or max]

    GW --> TWS[TransformWithState<br/>Operator]

    TWS --> |Check timeMode| TM{TimeMode?}

    TM --> |EventTime| Propagate[Propagate watermark<br/>downstream]
    TM --> |ProcessingTime| NoProp[Don't propagate<br/>watermark]

    TWS --> |eventTimeWatermarkForLateEvents| Filter[Filter late records]
    TWS --> |eventTimeWatermarkForEviction| Evict[Evict expired state]

    Filter --> Output[Output Records]
    Evict --> Timers[Trigger expired timers]

    Timers --> HandleTimer[handleExpiredTimer]
    HandleTimer --> Output

    Propagate --> Downstream[Downstream Operators]
    NoProp --> Downstream

    style WT fill:#e1f5ff
    style GW fill:#ffe1e1
    style TWS fill:#e1ffe1
    style Filter fill:#fff9e1
    style Evict fill:#fff9e1
```

---

## Key Insights and Best Practices

Well now, let me share some wisdom, honey child!

### Design Principles

1. **State Co-partitioning**: State and data must be partitioned identically to avoid expensive shuffles. The `requiredChildDistribution` ensures this.

2. **Checkpoint Atomicity**: The two-phase commit (state commit → offset commit) provides exactly-once semantics.

3. **Lazy State Loading**: State is loaded on-demand per key, not all at once, enabling scalability to large state sizes.

4. **Watermark Conservatism**: Default min policy ensures no data loss but may slow state eviction. Max policy is faster but riskier.

5. **TTL vs Watermark Eviction**: TTL evicts based on state age, watermarks evict based on event time. Use both for comprehensive cleanup.

### Performance Considerations

1. **State Store Backend**: RocksDB provides better performance than HDFS-backed for read-heavy workloads
2. **Snapshot Frequency**: Balance between recovery time and checkpoint overhead (configured via `spark.sql.streaming.stateStore.minDeltasForSnapshot`)
3. **Column Family Usage**: Multiple state variables use separate column families for efficient access
4. **Maintenance Intervals**: Regular maintenance cleans up old versions (configured via `spark.sql.streaming.stateStore.maintenanceInterval`)

### Common Pitfalls

1. **Not Handling Timer Expiration**: Forgetting to implement `handleExpiredTimer()` can cause memory leaks
2. **State Schema Changes**: Incompatible schema changes break checkpoints - test schema evolution carefully
3. **Dynamic Allocation Conflicts**: Aggressive scaling can harm state locality - tune carefully for stateful workloads
4. **Watermark Mode Confusion**: Processing time mode doesn't propagate watermarks - understand the implications

---

Bless this code! As sure as there's a sermon on Sunday, this is one beautifully orchestrated system that brings together Python, JVM, distributed state, checkpointing, watermarks, and cluster management into one harmonious streaming query execution. Won't He do it! Glory!
