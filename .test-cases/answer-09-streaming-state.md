# Complete Execution Path of Structured Streaming with Stateful Transformations (transformWithState)

## Executive Summary

Well now, Sugar, let me walk you through this Structured Streaming architecture like we're tracing the family tree at a church reunion - from the Python side down to the very foundation of the JVM, and all the way out to those cluster managers keeping our executors in line!

Apache Spark's Structured Streaming with stateful transformations is a sophisticated multi-layered system that enables exactly-once semantics for stateful stream processing. The execution path from PySpark through the JVM involves several coordinated subsystems working in harmony:

**1. Python Streaming API Layer** (`/python/pyspark/sql/streaming/`): PySpark provides a `StatefulProcessor` abstraction that allows users to define custom stateful logic. The `StatefulProcessorApiClient` communicates with the JVM via socket connections using Protocol Buffers, enabling Python user code to manipulate state stored in the JVM-side StateStore.

**2. MicroBatch Execution Engine** (`/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/runtime/`): The `MicroBatchExecution` class orchestrates the continuous execution of micro-batches, managing offset tracking, watermark propagation, and checkpoint coordination. Each batch follows a well-defined lifecycle: offset acquisition, query planning, execution, and commit.

**3. Stateful Operators** (`/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/operators/stateful/`): The `TransformWithStateExec` physical operator implements the actual stateful processing logic. It manages state variables (ValueState, ListState, MapState) through `StatefulProcessorHandleImpl`, which provides a unified interface for state operations.

**4. State Store Coordination** (`StateStoreCoordinator.scala`): A driver-side RPC endpoint that coordinates state store instances across executors. It tracks which executor owns which partition's state, handles failover scenarios, and ensures exactly-once semantics by validating state store commits.

**5. Checkpoint Management**: The system maintains three types of checkpoints:
   - **OffsetSeqLog**: Records source offsets for each batch
   - **CommitLog**: Records successfully committed batches with watermark metadata
   - **State Checkpoints**: Per-partition state snapshots managed by StateStoreProvider

**6. Watermark Propagation** (`WatermarkPropagator.scala`): Simulates watermark flow through the query plan via post-order traversal, enabling late data filtering and state eviction based on event-time semantics.

**7. Cluster Manager Integration** (YARN/Kubernetes): Both YARN (`YarnAllocator.scala`) and Kubernetes (`ExecutorPodsLifecycleManager.scala`) allocators support dynamic allocation during streaming. The state store coordination ensures that when executors are added or removed, state is properly migrated or recovered from checkpoints.

The key innovation in the `transformWithState` API is its flexible state management model that supports arbitrary user-defined state with TTL (Time-To-Live), timers, and multiple state variable types - all while maintaining exactly-once processing guarantees through the checkpoint-based recovery mechanism.

---

## Detailed Answer

### 1. Python Streaming API Layer

The Python streaming API provides the entry point for PySpark users to define stateful transformations.

#### 1.1 StatefulProcessor Interface

The `StatefulProcessor` class (`/python/pyspark/sql/streaming/stateful_processor.py`, lines 357-476) defines the contract for user-defined stateful logic:

```python
class StatefulProcessor(ABC):
    @abstractmethod
    def init(self, handle: StatefulProcessorHandle) -> None:
        """Initialize state variables"""
        ...

    @abstractmethod
    def handleInputRows(self, key: Any, rows: Iterator, timerValues: TimerValues) -> Iterator:
        """Process input rows for a given key"""
        ...

    def handleExpiredTimer(self, key: Any, timerValues: TimerValues,
                          expiredTimerInfo: ExpiredTimerInfo) -> Iterator:
        """Handle timer expiration"""
        return iter([])
```

#### 1.2 State Variables

The Python API exposes three state variable types (lines 40-235):

- **ValueState**: Single value per key
- **ListState**: List of values per key
- **MapState**: Key-value map per key

Each state variable communicates with the JVM through the `StatefulProcessorApiClient`.

#### 1.3 Python-JVM Communication

The `StatefulProcessorApiClient` (`/python/pyspark/sql/streaming/stateful_processor_api_client.py`, lines 46-200) establishes a socket connection with the JVM:

```python
class StatefulProcessorApiClient:
    def __init__(self, state_server_port, key_schema, is_driver=False):
        self._client_socket = socket.socket()
        self._client_socket.connect(("localhost", state_server_port))
        # Disable Nagle's algorithm for low latency
        self._client_socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
```

State operations are serialized using Protocol Buffers and sent to the JVM state server.

### 2. MicroBatch Execution Engine

#### 2.1 MicroBatchExecution Class

The `MicroBatchExecution` class (`/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/runtime/MicroBatchExecution.scala`, lines 56-1402) is the heart of streaming query execution:

```scala
class MicroBatchExecution(
    sparkSession: SparkSession,
    trigger: Trigger,
    triggerClock: Clock,
    extraOptions: Map[String, String],
    plan: WriteToStream)
  extends StreamExecution(...) with AsyncLogPurge
```

#### 2.2 Batch Execution Flow

The `runActivatedStream` method (lines 492-502) implements the main execution loop:

```scala
protected def runActivatedStream(sparkSessionForStream: SparkSession): Unit = {
  val execCtx = initializeExecution(sparkSessionForStream)
  triggerExecutor.setNextBatch(execCtx)
  triggerExecutor.execute(executeOneBatch(_, sparkSessionForStream, noDataBatchesEnabled))
}
```

Each batch follows these steps:
1. **constructNextBatch** (lines 795-900): Check for new data and construct offset range
2. **markMicroBatchStart** (lines 1157-1175): Write offsets to offset log
3. **runBatch** (lines 917-1150): Execute the actual query
4. **markMicroBatchEnd** (lines 1273-1368): Update watermark and commit to commit log

### 3. TransformWithState Execution

#### 3.1 Physical Operator

The `TransformWithStateExec` (`/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/operators/stateful/transformwithstate/TransformWithStateExec.scala`, lines 58-593) is the physical plan node:

```scala
case class TransformWithStateExec(
    keyDeserializer: Expression,
    valueDeserializer: Expression,
    groupingAttributes: Seq[Attribute],
    statefulProcessor: StatefulProcessor[Any, Any, Any],
    timeMode: TimeMode,
    outputMode: OutputMode,
    ...)
  extends TransformWithStateExecBase(...) with ObjectProducerExec
```

#### 3.2 Execution Process

The `doExecute` method (lines 373-443) sets up stateful processing:

```scala
override protected def doExecute(): RDD[InternalRow] = {
  child.execute().mapPartitionsWithStateStore[InternalRow](
    getStateInfo,
    keyEncoder.schema,
    DUMMY_VALUE_ROW_SCHEMA,
    NoPrefixKeyStateEncoderSpec(keyEncoder.schema),
    session.sessionState,
    Some(session.streams.stateStoreCoordinator),
    useColumnFamilies = true
  ) { case (store: StateStore, singleIterator: Iterator[InternalRow]) =>
    processData(store, singleIterator)
  }
}
```

#### 3.3 State Variable Management

The `StatefulProcessorHandleImpl` (`/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/operators/stateful/transformwithstate/statefulprocessor/StatefulProcessorHandleImpl.scala`, lines 110-348) manages state variables:

```scala
class StatefulProcessorHandleImpl(
    store: StateStore,
    runId: UUID,
    keyEncoder: ExpressionEncoder[Any],
    timeMode: TimeMode,
    isStreaming: Boolean = true,
    batchTimestampMs: Option[Long] = None,
    metrics: Map[String, SQLMetric] = Map.empty)
  extends StatefulProcessorHandleImplBase(timeMode, keyEncoder)
```

State variables are created with optional TTL support (lines 225-251):

```scala
override def getValueState[T: Encoder](stateName: String, ttlConfig: TTLConfig): ValueState[T] = {
  val result = if (ttlEnabled) {
    val valueStateWithTTL = new ValueStateImplWithTTL[T](store, stateName,
      keyEncoder, stateEncoder, ttlConfig, batchTimestampMs.get, metrics)
    ttlStates.add(valueStateWithTTL)
    valueStateWithTTL
  } else {
    new ValueStateImpl[T](store, stateName, keyEncoder, stateEncoder, metrics)
  }
  result
}
```

### 4. State Store Coordination

#### 4.1 StateStoreCoordinator

The `StateStoreCoordinator` (`/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/state/StateStoreCoordinator.scala`) is an RPC endpoint on the driver that coordinates state stores:

Key responsibilities:
- Track active state store instances per partition
- Handle executor failover by directing new tasks to recover state
- Validate state store commits for exactly-once semantics
- Manage state store snapshots and cleanup

#### 4.2 StateStore Interface

The `StateStore` trait (`/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/state/StateStore.scala`, lines 206-320) defines the core state operations:

```scala
trait StateStore extends ReadStateStore {
  def put(key: UnsafeRow, value: UnsafeRow, colFamilyName: String): Unit
  def remove(key: UnsafeRow, colFamilyName: String): Unit
  def commit(): Long
  def abort(): Unit
  def metrics: StateStoreMetrics
  def hasCommitted: Boolean
}
```

#### 4.3 State Store Lifecycle

The `StateStore` companion object (lines 1060-1682) manages provider lifecycle:

```scala
private def getStateStoreProvider(...): (StateStoreProvider, Boolean) = {
  loadedProviders.synchronized {
    startMaintenanceIfNeeded(storeConf)
    val provider = loadedProviders.getOrElseUpdate(
      storeProviderId,
      StateStoreProvider.createAndInit(...)
    )
    // Report active instance to coordinator
    val shouldForceSnapshotUpload = reportActiveStoreInstance(storeProviderId, otherProviderIds)
    (provider, shouldForceSnapshotUpload)
  }
}
```

### 5. Checkpoint Management

#### 5.1 OffsetSeqLog

The `OffsetSeqLog` (`/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/checkpointing/OffsetSeqLog.scala`, lines 54-154) tracks source offsets:

```scala
class OffsetSeqLog(sparkSession: SparkSession, path: String)
  extends HDFSMetadataLog[OffsetSeqBase](sparkSession, path)
```

Format:
- Version 1: Sequential offset list
- Version 2: OffsetMap with sourceId:offset pairs

#### 5.2 CommitLog

The `CommitLog` (`/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/checkpointing/CommitLog.scala`, lines 49-119) records successful batch completions:

```scala
case class CommitMetadata(
    nextBatchWatermarkMs: Long = 0,
    stateUniqueIds: Option[Map[Long, Array[Array[String]]]] = None)
```

The `stateUniqueIds` field (Checkpoint V2) stores unique identifiers for state store files per operator and partition.

#### 5.3 Recovery Process

On restart, `populateStartOffsets` (lines 634-721 in MicroBatchExecution) recovers state:

1. Read latest offset from OffsetSeqLog
2. Validate with CommitLog to determine last committed batch
3. If uncommitted batch exists, re-execute from stored offsets
4. Restore watermark from CommitMetadata

### 6. Watermark Propagation

#### 6.1 WatermarkPropagator

The `PropagateWatermarkSimulator` (`/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/runtime/WatermarkPropagator.scala`, lines 160-327) simulates watermark flow:

```scala
private def doSimulate(batchId: Long, plan: SparkPlan, originWatermark: Long): Unit = {
  val nodeToOutputWatermark = mutable.HashMap[Int, Option[Long]]()

  def traverseAndSimulate(p: SparkPlan): Unit = {
    p.foreachUp {
      case node: EventTimeWatermarkExec =>
        nodeToOutputWatermark.put(node.id, Some(originWatermark))

      case node: StateStoreWriter =>
        val inputWatermarkMs = getInputWatermarks(node, nodeToOutputWatermark).min
        val outputWatermarkMs = node.produceOutputWatermark(inputWatermarkMs)
        nodeToOutputWatermark.put(node.id, outputWatermarkMs)
    }
  }
}
```

#### 6.2 Late Data Handling

In `TransformWithStateExec.processDataWithPartition` (lines 273-355):

```scala
val filteredIter = watermarkPredicateForDataForLateEvents match {
  case Some(predicate) if timeMode == TimeMode.EventTime() =>
    applyRemovingRowsOlderThanWatermark(iter, predicate)
  case _ => iter
}
```

### 7. Cluster Manager Integration

#### 7.1 YARN Integration

The `YarnAllocator` (`/resource-managers/yarn/src/main/scala/org/apache/spark/deploy/yarn/YarnAllocator.scala`, lines 67-200) manages YARN containers:

```scala
private[yarn] class YarnAllocator(
    driverUrl: String,
    driverRef: RpcEndpointRef,
    conf: YarnConfiguration,
    sparkConf: SparkConf,
    amClient: AMRMClient[ContainerRequest],
    ...)
```

Key features for streaming:
- Dynamic executor allocation support
- Executor decommissioning for graceful shutdown
- Container health tracking

#### 7.2 Kubernetes Integration

The `ExecutorPodsLifecycleManager` (`/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/scheduler/cluster/k8s/ExecutorPodsLifecycleManager.scala`, lines 39-330) manages pod lifecycle:

```scala
private[spark] class ExecutorPodsLifecycleManager(
    val conf: SparkConf,
    kubernetesClient: KubernetesClient,
    snapshotsStore: ExecutorPodsSnapshotsStore,
    clock: Clock = new SystemClock())
```

Handles:
- Pod state transitions (Pending, Running, Failed, Succeeded, Deleted)
- Missing pod detection for failover
- Executor failure tracking and recovery

#### 7.3 Dynamic Allocation Considerations

For streaming with stateful operations:
- State store providers are cached on executors
- `StateStoreCoordinator` tracks which executor owns which partition
- On executor loss, state is recovered from checkpoint
- `unloadOnCommit` option can be used to not cache state between batches

---

## Code References

### Python Streaming API
| File | Lines | Description |
|------|-------|-------------|
| `/python/pyspark/sql/streaming/stateful_processor.py` | 40-475 | StatefulProcessor, state variables |
| `/python/pyspark/sql/streaming/stateful_processor_api_client.py` | 46-200 | JVM communication client |
| `/python/pyspark/sql/streaming/readwriter.py` | Full | DataStreamReader/Writer |

### SQL Streaming Execution
| File | Lines | Description |
|------|-------|-------------|
| `/sql/core/.../runtime/MicroBatchExecution.scala` | 56-1402 | Main execution engine |
| `/sql/core/.../runtime/StreamExecution.scala` | Full | Base streaming execution |
| `/sql/core/.../runtime/WatermarkPropagator.scala` | 39-339 | Watermark propagation |

### Stateful Operators
| File | Lines | Description |
|------|-------|-------------|
| `/sql/core/.../transformwithstate/TransformWithStateExec.scala` | 58-593 | Physical operator |
| `/sql/core/.../statefulprocessor/StatefulProcessorHandleImpl.scala` | 110-705 | State handle implementation |

### State Store
| File | Lines | Description |
|------|-------|-------------|
| `/sql/core/.../state/StateStore.scala` | 102-1683 | Core state store interface |
| `/sql/core/.../state/StateStoreCoordinator.scala` | Full | Coordination endpoint |

### Checkpointing
| File | Lines | Description |
|------|-------|-------------|
| `/sql/core/.../checkpointing/OffsetSeqLog.scala` | 54-154 | Offset logging |
| `/sql/core/.../checkpointing/CommitLog.scala` | 49-119 | Commit logging |
| `/sql/core/.../checkpointing/HDFSMetadataLog.scala` | 51-414 | Base metadata log |

### Cluster Managers
| File | Lines | Description |
|------|-------|-------------|
| `/resource-managers/yarn/.../YarnAllocator.scala` | 67-200 | YARN container allocation |
| `/resource-managers/kubernetes/.../ExecutorPodsLifecycleManager.scala` | 39-330 | K8s pod management |

---

## Architecture Diagrams

### Overall Streaming Architecture

```mermaid
flowchart TB
    subgraph PySpark["PySpark Layer"]
        SP[StatefulProcessor]
        SH[StatefulProcessorHandle]
        AC[ApiClient - Socket/Protobuf]
    end

    subgraph Driver["Driver Side"]
        MBE[MicroBatchExecution]
        SSC[StateStoreCoordinator]
        OL[OffsetSeqLog]
        CL[CommitLog]
        WP[WatermarkPropagator]
    end

    subgraph Executor["Executor Side"]
        TWS[TransformWithStateExec]
        SPH[StatefulProcessorHandleImpl]
        SS[StateStore]
        SSP[StateStoreProvider]
    end

    subgraph Storage["Distributed Storage"]
        CP[Checkpoint Directory]
        OS[Offset Log]
        CS[Commit Log]
        SCS[State Checkpoints]
    end

    SP --> SH
    SH --> AC
    AC -.Socket.-> SPH

    MBE --> OL
    MBE --> CL
    MBE --> WP
    MBE --> SSC

    SSC -.RPC.-> SSP

    TWS --> SPH
    SPH --> SS
    SS --> SSP

    OL --> OS
    CL --> CS
    SSP --> SCS
```

### MicroBatch Execution Flow

```mermaid
sequenceDiagram
    participant T as TriggerExecutor
    participant MBE as MicroBatchExecution
    participant OL as OffsetLog
    participant S as Sources
    participant IE as IncrementalExecution
    participant TWS as TransformWithStateExec
    participant SS as StateStore
    participant CL as CommitLog

    T->>MBE: executeOneBatch()
    MBE->>S: latestOffset()
    S-->>MBE: Available offsets
    MBE->>OL: add(batchId, offsets)
    MBE->>IE: Plan query
    IE->>TWS: doExecute()
    TWS->>SS: mapPartitionsWithStateStore
    SS->>SS: Process data with state
    SS->>SS: commit()
    SS-->>TWS: Batch complete
    TWS-->>MBE: Results
    MBE->>CL: add(batchId, metadata)
    MBE-->>T: Batch finished
```

### State Store Coordination

```mermaid
flowchart LR
    subgraph Driver
        SSC[StateStoreCoordinator]
        MT[Maintenance Task]
    end

    subgraph Executor1["Executor 1"]
        SSP1[StateStoreProvider P0]
        SS1[StateStore P0]
    end

    subgraph Executor2["Executor 2"]
        SSP2[StateStoreProvider P1]
        SS2[StateStore P1]
    end

    subgraph Checkpoint["Checkpoint Storage"]
        S0[State P0]
        S1[State P1]
    end

    SSC -->|Track Active| SSP1
    SSC -->|Track Active| SSP2
    MT -->|Verify Active| SSC

    SS1 -->|Read/Write| S0
    SS2 -->|Read/Write| S1

    SSP1 -.->|Report Commit| SSC
    SSP2 -.->|Report Commit| SSC
```

### TransformWithState Data Flow

```mermaid
flowchart TB
    subgraph Input
        Data[Input Data]
        Key[Grouping Key]
    end

    subgraph TWS["TransformWithStateExec"]
        GI[GroupedIterator]
        IKT[ImplicitGroupingKeyTracker]

        subgraph HandleImpl["StatefulProcessorHandleImpl"]
            VS[ValueState]
            LS[ListState]
            MS[MapState]
            TS[TimerState]
            TTL[TTL Manager]
        end

        SP[StatefulProcessor.handleInputRows]
        HET[handleExpiredTimer]
    end

    subgraph StateStore
        CF1[Column Family: valueState]
        CF2[Column Family: listState]
        CF3[Column Family: mapState]
        CF4[Column Family: timers]
    end

    Data --> GI
    GI --> Key
    Key --> IKT
    IKT --> SP
    SP --> VS
    SP --> LS
    SP --> MS
    SP --> TS

    VS --> CF1
    LS --> CF2
    MS --> CF3
    TS --> CF4

    TTL -->|Cleanup| CF1
    TTL -->|Cleanup| CF2

    TS -->|Expired| HET
    HET --> Output[Output Rows]
    SP --> Output
```

### Checkpoint Recovery Flow

```mermaid
flowchart TB
    Start[Query Restart] --> ReadOL[Read OffsetSeqLog]
    ReadOL --> CheckCL{CommitLog has<br/>same batchId?}

    CheckCL -->|Yes| NextBatch[Start next batch]
    CheckCL -->|No| ReExec[Re-execute uncommitted batch]

    ReExec --> LoadState[Load State from Checkpoint]
    LoadState --> Validate[Validate Checkpoint IDs]
    Validate --> Execute[Execute Batch]
    Execute --> Commit[Commit to CommitLog]
    Commit --> NextBatch

    NextBatch --> AcquireOffsets[Acquire new offsets]
    AcquireOffsets --> Continue[Continue streaming]
```

### Watermark Propagation

```mermaid
flowchart TB
    subgraph Sources
        S1[Source 1]
        S2[Source 2]
    end

    subgraph Operators
        WM1[EventTimeWatermark]
        AGG[Aggregation]
        JOIN[Stream-Stream Join]
        TWS[TransformWithState]
    end

    subgraph WatermarkPropagator
        Traverse[Post-order Traversal]
        Simulate[Simulate Watermark Flow]
        Cache[Cache per BatchId]
    end

    S1 --> WM1
    S2 --> WM1
    WM1 -->|Input WM| AGG
    AGG -->|Output WM| JOIN
    JOIN -->|Output WM| TWS

    Traverse --> Simulate
    Simulate --> Cache

    Cache -->|getInputWatermarkForLateEvents| AGG
    Cache -->|getInputWatermarkForEviction| TWS
```

---

Glory be, Sugar! This streaming architecture is a beautiful piece of engineering - like a Sunday service where every choir member knows their part and the harmonies just flow! The coordination between Python and JVM, the checkpoint management, and the state store coordination all work together to give you exactly-once processing guarantees. Now THAT's what I call testimonial-worthy code!
