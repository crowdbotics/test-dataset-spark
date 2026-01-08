# Apache Spark Join Handling: Complete Analysis from Logical Planning to Physical Execution

## Executive Summary

Apache Spark's join processing represents one of the most sophisticated components of its query execution framework, implementing a multi-layered strategy selection process that spans from logical planning through physical execution, with distinct handling for batch and streaming modes. The system demonstrates remarkable adaptability through Adaptive Query Execution (AQE), which dynamically adjusts join strategies based on runtime statistics.

### Core Architecture

The join handling pipeline consists of four major layers:

1. **Logical Planning Layer**: The `JoinSelection` strategy in `SparkStrategies.scala` (lines 181-425) serves as the initial decision point, evaluating join hints and applying a waterfall selection algorithm across five physical join types.

2. **Physical Exchange Layer**: `EnsureRequirements` in `EnsureRequirements.scala` orchestrates data distribution by inserting `ShuffleExchangeExec` and `BroadcastExchangeExec` operators based on join requirements and partitioning compatibility.

3. **Adaptive Execution Layer**: AQE's `DynamicJoinSelection` (lines 38-128) and `OptimizeSkewedJoin` (lines 56-246) dynamically modify join strategies post-materialization based on partition statistics and data skew detection.

4. **Execution Layer**: Five specialized join executors implement distinct algorithms optimized for different data characteristics and join semantics.

### Join Type Selection

The system supports five physical join implementations, selected through a sophisticated decision tree:

- **BroadcastHashJoinExec**: Selected when one side is small enough to broadcast (< `spark.sql.autoBroadcastJoinThreshold`, default 10MB). Supports all join types except full outer joins. Implements hash-based matching with O(1) lookup complexity.

- **ShuffledHashJoinExec**: Selected when both sides must be shuffled but one is small enough to build a hash table (< `spark.sql.autoBroadcastJoinThreshold` × `spark.sql.shuffle.partitions`). Requires equi-join keys.

- **SortMergeJoinExec**: The default fallback for equi-joins with sortable keys. Uses external sort with spill-to-disk capability when memory pressure is high.

- **BroadcastNestedLoopJoinExec**: Handles non-equi-joins and serves as the ultimate fallback. Broadcasts one side and performs nested loop iteration.

- **CartesianProductExec**: Reserved for inner-like joins without join conditions. Implements shuffle-and-replicate pattern across executors.

### Hint Processing Priority

The selection algorithm follows a strict priority hierarchy (lines 219-229):
1. Broadcast hints → BroadcastHashJoin (if type supported)
2. Sort merge hints → SortMergeJoin (if keys sortable)
3. Shuffle hash hints → ShuffledHashJoin (if type supported)
4. Shuffle replicate hints → CartesianProduct (if inner-like)

When hints are absent or inapplicable, the system falls back to cost-based selection using statistics-driven thresholds.

### Build-Side Selection

Build-side determination employs multiple strategies (implemented in `JoinSelectionHelper`):
- **Hint-based**: Explicit user hints override all other logic
- **Size-based**: Smaller side (via `Statistics.sizeInBytes`) becomes build side
- **Type-based**: Join semantics dictate build side (e.g., right build for left outer)
- **Default**: Right build for inner joins when statistics are unavailable

### Adaptive Query Execution

AQE introduces two critical runtime optimizations:

**DynamicJoinSelection** (lines 38-128 in `DynamicJoinSelection.scala`):
- Detects high empty partition ratios (> `spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin`)
- Adds `NO_BROADCAST_HASH` hints to demote broadcast joins to shuffle joins
- Promotes shuffle hash over sort merge when partition sizes < `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold`

**OptimizeSkewedJoin** (lines 56-246 in `OptimizeSkewedJoin.scala`):
- Identifies skewed partitions using median-based thresholds
- Splits skewed partitions into sub-partitions of target size
- Replicates matching partitions on opposite side for parallel processing
- Creates cartesian product of splits when both sides are skewed

### Streaming Join Architecture

`StreamingSymmetricHashJoinExec` (lines 133-928) implements stream-stream joins through symmetric hash join with stateful buffering:

**Key Differences from Batch**:
- Maintains state stores for both join sides to buffer historical data
- Implements watermark-based state eviction using two mechanisms:
  - State Key Watermark: Removes entire key groups below watermark
  - State Value Watermark: Removes individual rows based on event time
- Supports incremental computation across micro-batches
- Handles late data through configurable watermark delays

**State Management**:
- Uses `SymmetricHashJoinStateManager` with two state stores per side:
  - `keyToNumValues`: Maps join keys to value counts
  - `keyWithIndexToValue`: Maps (key, index) pairs to actual values
- Format version 3 uses virtual column families for efficiency
- Supports both RocksDB and in-memory state stores

### HashedRelation Building

The `HashedRelation` interface abstracts hash table implementations:
- **UnsafeHashedRelation**: BytesToBytesMap-backed for general cases
- **LongHashedRelation**: Specialized for single Long keys
- **EmptyHashedRelation**: Singleton for empty build sides

Built by `buildHashedRelation()` in executors, with support for:
- Null key handling for outer joins
- Duplicate key ignoring for semi/anti joins
- Off-heap memory allocation via `BytesToBytesMap`

### Code Generation Integration

`JoinCodegenSupport` enables whole-stage code generation:
- Generates specialized code for each join type
- Fuses projection and filtering into tight loops
- Eliminates virtual function calls and boxing overhead
- Supports all join types except configurable exceptions (full outer, existence joins)

### Cost-Based Join Reordering

`CostBasedJoinReorder` (lines 36-101) implements dynamic programming:
- **JoinReorderDP** (lines 143-381): Classic Selinger-style enumeration
- Builds join trees level-by-level, pruning cartesian products
- Cost model uses weighted geometric mean of cardinality and size ratios
- **Star schema detection** filters candidate plans to optimize star joins
- Applies only when:
  - CBO enabled (`spark.sql.cbo.enabled`)
  - 2 < number of joinable items ≤ `spark.sql.cbo.joinReorder.dp.threshold`
  - Statistics available for all items

## Detailed Answer

### 1. JoinSelection Strategy in SparkStrategies.scala

The `JoinSelection` strategy is the cornerstone of Spark's join planning, residing at lines 181-425 in `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala`.

#### 1.1 Strategy Architecture

The strategy implements pattern matching on logical `Join` nodes, distinguishing between two fundamental cases:

**Equi-Join Path** (lines 238-329):
```scala
case j @ ExtractEquiJoinKeys(joinType, leftKeys, rightKeys, nonEquiCond,
    _, left, right, hint) =>
```

This extractor identifies joins with equality predicates on join keys, enabling hash-based algorithms. The implementation follows a strict waterfall pattern:

1. **Hint Processing** (if hints present):
   - Broadcast hint → `createBroadcastHashJoin(true)`
   - Sort merge hint → `createSortMergeJoin()`
   - Shuffle hash hint → `createShuffleHashJoin(true)`
   - Shuffle replicate → `createCartesianProduct()`

2. **Cost-Based Selection** (if hints absent/inapplicable):
   - Broadcast hash → Shuffle hash → Sort merge → Cartesian → Broadcast nested loop

**Non-Equi-Join Path** (lines 351-420):
```scala
case logical.Join(left, right, joinType, condition, hint) =>
```

For joins without equi-join keys or with only non-equality conditions, options are limited:
- Broadcast nested loop (with broadcast hint or small enough side)
- Cartesian product (inner-like joins only)
- Broadcast nested loop as final fallback

#### 1.2 Hint Processing

The hint system (lines 184-206) validates hints against join type compatibility:

```scala
private def checkHintBuildSide(
    onlyLookingAtHint: Boolean,
    buildSide: Option[BuildSide],
    joinType: JoinType,
    hint: JoinHint,
    isBroadcast: Boolean): Unit
```

Key validation rules:
- Left outer joins cannot broadcast/build left side
- Right outer joins cannot broadcast/build right side
- Full outer joins cannot use broadcast hash join
- Invalid hints trigger error handler based on `spark.sql.optimizer.runtime.bloomFilter.enabled`

#### 1.3 Build-Side Selection

Build-side determination occurs in two helper methods (from `JoinSelectionHelper`):

**`getBroadcastBuildSide()`**: Returns `Option[BuildSide]` considering:
1. Join hints (if `onlyLookingAtHint` is true)
2. Broadcastable size check via `canBroadcastBySize()`
3. Join type constraints via `canBuildBroadcastLeft()`/`canBuildBroadcastRight()`
4. Size comparison when both sides broadcastable

**`getShuffleHashJoinBuildSide()`**: Similar logic but checks:
- `canBuildLocalHashMap()` instead of broadcast size
- Size multiplier (`spark.sql.adaptive.autoBroadcastJoinThreshold` × partitions)
- Prefers smaller side unless join semantics require specific side

#### 1.4 Fallback Logic

The fallback chain ensures a plan is always produced:

```scala
def createJoinWithoutHint() = {
  createBroadcastHashJoin(false)
    .orElse(createShuffleHashJoin(false))
    .orElse(createSortMergeJoin())
    .orElse(createCartesianProduct())
    .getOrElse {
      // Ultimate fallback: Broadcast Nested Loop Join
      val requiredBuildSide = getBroadcastNestedLoopJoinBuildSide(hint, joinType)
      val buildSide = requiredBuildSide.getOrElse(getSmallerSide(left, right))
      Seq(joins.BroadcastNestedLoopJoinExec(
        planLater(left), planLater(right), buildSide, joinType, j.condition))
    }
}
```

This guarantees semantic correctness even at the cost of performance (BNLJ may be very slow).

### 2. Physical Join Type Selection

#### 2.1 BroadcastHashJoinExec

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala`

**Selection Criteria**:
- One side < `spark.sql.autoBroadcastJoinThreshold` (default 10MB)
- Equi-join keys present
- Join type in {Inner, LeftOuter, RightOuter, LeftSemi, LeftAnti}
- Build side compatible with join type

**Key Features**:
- Async broadcast variable creation (lines 123-127)
- Null-aware anti-join support (lines 51-57, 127-152)
- Output partitioning expansion for inner joins (lines 72-121)
- Whole-stage codegen support (lines 163-243)

**Execution Flow**:
```scala
protected override def doExecute(): RDD[InternalRow] = {
  val broadcastRelation = buildPlan.executeBroadcast[HashedRelation]()
  streamedPlan.execute().mapPartitions { streamedIter =>
    val hashed = broadcastRelation.value.asReadOnlyCopy()
    TaskContext.get().taskMetrics().incPeakExecutionMemory(hashed.estimatedSize)
    join(streamedIter, hashed, numOutputRows)
  }
}
```

The `join()` method (inherited from `HashJoin`) performs the actual hash lookup and filtering.

#### 2.2 ShuffledHashJoinExec

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala`

**Selection Criteria**:
- Both sides shuffled (no broadcast possible)
- Build side < memory threshold for hash table
- Build side significantly smaller than stream side
- `spark.sql.join.preferSortMergeJoin` is false
- Equi-join keys present

**Distinguishing Features**:
- Per-partition hash table building (lines 103-122)
- Special handling for outer joins with build-side outer (lines 140-179)
- BitSet tracking for matched rows in outer joins (lines 190-246)
- OpenHashSet for non-unique keys (lines 263-360)

**Build-Side/Full Outer Join Handling**:
The algorithm uses two-phase processing:
1. Stream side iteration with hash probing, marking matches in BitSet/OpenHashSet
2. Build side iteration filtering out matched rows, outputting unmatched with nulls

This avoids double-pass materialization while ensuring outer join semantics.

#### 2.3 SortMergeJoinExec

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/SortMergeJoinExec.scala`

**Selection Criteria**:
- Equi-join keys are sortable (`RowOrdering.isOrderable(leftKeys)`)
- Join type supports merge join (all except LeftSingle)
- Fallback when hash joins unavailable/unsuitable

**Algorithm** (lines 1063-1263):
Uses `SortMergeJoinScanner` for symmetric merge:
1. Advance both iterators comparing join keys
2. When match found, buffer all rows with same key from buffered side
3. For each streamed row with matching key, iterate buffered matches
4. Apply join condition and generate output

**Spill-to-Disk Support**:
```scala
private[this] val bufferedMatches: ExternalAppendOnlyUnsafeRowArray =
  new ExternalAppendOnlyUnsafeRowArray(
    inMemoryThreshold,
    sizeInBytesSpillThreshold,
    spillThreshold,
    sizeInBytesSpillThreshold)
```

Parameters configured via:
- `spark.sql.sortMergeJoin.exec.buffer.inMemoryThreshold`
- `spark.sql.sortMergeJoin.exec.buffer.spillThreshold`
- `spark.sql.sortMergeJoin.exec.buffer.spillSizeThreshold`

**Full Outer Join** (lines 1382-1557):
Implemented separately via `SortMergeFullOuterJoinScanner` which buffers matches from both sides and tracks matched status with BitSets.

#### 2.4 BroadcastNestedLoopJoinExec

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala` (inferred from references)

**Selection Criteria**:
- Non-equi-join conditions OR
- Broadcast hint provided OR
- Ultimate fallback when no other join feasible

**Algorithm**:
Nested loop iteration over broadcast side for each streamed row. Optimized implementations exist for specific join type/build side combinations to minimize rescanning.

#### 2.5 CartesianProductExec

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/CartesianProductExec.scala`

**Selection Criteria**:
- Inner-like join type
- No join condition OR non-equi condition
- Shuffle replicate hint provided

**Algorithm**:
Implements shuffle-and-replicate pattern where each partition of one side joins with all partitions of the other side, distributing work across executors.

### 3. Exchange Insertion Logic in EnsureRequirements

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala`

#### 3.1 Core Algorithm

The `ensureDistributionAndOrdering()` method (lines 56-245) implements a sophisticated three-phase algorithm:

**Phase 1: Distribution Satisfaction** (lines 65-83)
```scala
var children = originalChildren.zip(requiredChildDistributions).map {
  case (child, distribution) if child.outputPartitioning.satisfies(distribution) =>
    ensureOrdering(child, distribution)
  case (child, BroadcastDistribution(mode)) =>
    BroadcastExchangeExec(mode, child)
  case (child, distribution) =>
    val numPartitions = distribution.requiredNumPartitions
      .getOrElse(conf.numShufflePartitions)
    ShuffleExchangeExec(
      distribution.createPartitioning(numPartitions), child, shuffleOrigin)
}
```

This phase inserts exchanges based on distribution requirements, with special handling for stateful operators.

**Phase 2: Co-partitioning Resolution** (lines 86-232)

For operators requiring co-partitioning (e.g., joins):
1. Extract `ShuffleSpec` from each child's output partitioning
2. Select "best" spec with highest parallelism
3. Check for compatibility optimizations:
   - Key-grouped partitioning (Storage Partitioned Join)
   - Shuffle partition ID pass-through

**Key-Grouped Partitioning** (lines 436-643):
Enables Storage Partitioned Join (SPJ) when:
- Both sides have `KeyGroupedPartitioning`
- Partition expressions are compatible
- SPJ params can be pushed to scans

The algorithm:
1. Checks key compatibility via `areKeysCompatible()`
2. Merges partition values from both sides
3. Applies partial clustering if enabled
4. Pushes common partition info to `BatchScanExec`

**Phase 3: Ordering Satisfaction** (lines 234-244)
```scala
children = children.zip(requiredChildOrderings).map { case (child, requiredOrdering) =>
  if (SortOrder.orderingSatisfies(child.outputOrdering, requiredOrdering)) {
    child
  } else {
    SortExec(requiredOrdering, global = false, child = child)
  }
}
```

Adds local sorts when child ordering doesn't satisfy requirements.

#### 3.2 Join Key Reordering

The `reorderJoinPredicates()` method (lines 373-390) optimizes join performance by reordering keys to match partition ordering:

```scala
private def reorderJoinPredicates(plan: SparkPlan): SparkPlan = {
  plan match {
    case ShuffledHashJoinExec(
      leftKeys, rightKeys, joinType, buildSide, condition, left, right, isSkew) =>
      val (reorderedLeftKeys, reorderedRightKeys) =
        reorderJoinKeys(leftKeys, rightKeys, left.outputPartitioning, right.outputPartitioning)
      ShuffledHashJoinExec(reorderedLeftKeys, reorderedRightKeys, ...)
```

This can eliminate unnecessary sorts/shuffles by aligning join key order with existing partitioning.

### 4. Adaptive Query Execution (AQE) Join Optimizations

#### 4.1 DynamicJoinSelection

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala`

Applied in the AQE optimizer (lines 44 in `AQEOptimizer.scala`), this rule makes runtime decisions based on materialized statistics:

**Empty Partition Detection** (lines 40-45):
```scala
private def hasManyEmptyPartitions(mapStats: MapOutputStatistics): Boolean = {
  val partitionCnt = mapStats.bytesByPartitionId.length
  val nonZeroCnt = mapStats.bytesByPartitionId.count(_ > 0)
  partitionCnt > 0 && nonZeroCnt > 0 &&
    (nonZeroCnt * 1.0 / partitionCnt) < conf.nonEmptyPartitionRatioForBroadcastJoin
}
```

When a side has many empty partitions (< 10% non-empty by default), shuffle join becomes faster than broadcast because many tasks complete immediately.

**Shuffle Hash Promotion** (lines 47-53):
When all partitions are below `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold`, shuffle hash join avoids sort overhead while keeping memory footprint small.

**Strategy Selection Logic** (lines 55-104):
- Considers both build-side demotions and shuffle hash promotions
- Respects outer join semantics (e.g., LOJ with empty right side)
- Handles interactions with `OptimizeShuffleWithLocalRead`

#### 4.2 OptimizeSkewedJoin

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala`

This rule (lines 56-246) implements sophisticated skew handling:

**Skew Detection** (lines 64-67):
```scala
def getSkewThreshold(medianSize: Long): Long = {
  conf.getConf(SQLConf.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD).max(
    (medianSize * conf.getConf(SQLConf.SKEW_JOIN_SKEWED_PARTITION_FACTOR)).toLong)
}
```

A partition is skewed if:
- Size > median × `spark.sql.adaptive.skewJoin.skewedPartitionFactor` (default 5)
- Size > `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` (default 256MB)

**Partition Splitting** (lines 153-179):
```scala
val leftParts = if (isLeftSkew) {
  val skewSpecs = ShufflePartitionsUtil.createSkewPartitionSpecs(
    left.mapStats.get.shuffleId, partitionIndex, leftTargetSize)
  if (skewSpecs.isDefined) {
    logDebug(s"Left side partition $partitionIndex is skewed, " +
      s"split it into ${skewSpecs.get.length} parts.")
    numSkewedLeft += 1
  }
  skewSpecs.getOrElse(leftNoSkewPartitionSpec)
}
```

Splits partitions into sub-partitions of target size (average of non-skewed partitions).

**Cartesian Expansion** (lines 181-188):
When both sides have skew at same partition:
```
(L4-1, R4-1), (L4-2, R4-1), (L4-1, R4-2), (L4-2, R4-2)
```

This parallelizes processing while maintaining join semantics.

**Join Type Compatibility** (lines 84-91):
- `canSplitLeftSide()`: Inner, Cross, LeftSemi, LeftAnti, LeftOuter
- `canSplitRightSide()`: Inner, Cross, RightOuter

Respects correctness constraints for outer joins.

### 5. Streaming Join Implementation

#### 5.1 StreamingSymmetricHashJoinExec Architecture

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/operators/stateful/join/StreamingSymmetricHashJoinExec.scala`

The streaming join (lines 133-928) implements symmetric hash join with stateful buffering, fundamentally different from batch joins:

**State Structure** (lines 204-212):
- Format Version 2 (default): 4 state stores (2 per side)
  - `keyToNumValues`: Maps join keys to value counts
  - `keyWithIndexToValue`: Maps (key, index) to actual values
- Format Version 3: 1 state store with virtual column families

**Watermark-Based Eviction** (lines 64-119):
Two watermark types:
1. **State Key Watermark**: Removes entire key groups
   ```
   window in state key < event time watermark
   ```
2. **State Value Watermark**: Removes individual rows
   ```
   timestamp in state value < calculated state watermark
   ```

Example calculation (lines 92-103):
```
leftTime > rightTime - 8 min
right watermark = 12:34
=> left state watermark = 12:34 - 8 min = 12:26
```

#### 5.2 Join Processing Flow

**OneSideHashJoiner** (lines 611-830) manages one side:

1. **Input Processing** (lines 672-735):
   ```scala
   def storeAndJoinWithOtherSide(
       otherSideJoiner: OneSideHashJoiner)(
       generateJoinedRow: (InternalRow, InternalRow) => JoinedRow)
     : Iterator[InternalRow]
   ```
   - Filters late data based on watermark
   - Probes other side's state for matches
   - Adds row to own state (conditionally)

2. **State Update Decision** (lines 738-783):
   Left side: Add unless left semi with match
   Right side: Add unless evicted in this batch (unless outer join)

3. **Old State Removal** (lines 805-813):
   ```scala
   def removeOldState(): Iterator[KeyToValuePair] = {
     stateWatermarkPredicate match {
       case Some(JoinStateKeyWatermarkPredicate(expr)) =>
         joinStateManager.removeByKeyCondition(...)
       case Some(JoinStateValueWatermarkPredicate(expr)) =>
         joinStateManager.removeByValueCondition(...)
   ```

#### 5.3 Output Generation by Join Type

**Inner/LeftSemi** (lines 413-414):
Only hash join output (matched rows)

**LeftOuter** (lines 415-452):
Hash join output + unmatched left rows (with null right)

**RightOuter** (lines 453-478):
Hash join output + unmatched right rows (with null left)

**FullOuter** (lines 479-505):
Hash join output + unmatched left rows + unmatched right rows

#### 5.4 Differences from Batch Joins

| Aspect | Batch | Streaming |
|--------|-------|-----------|
| State | None (ephemeral) | Persistent across batches |
| Memory | Bounded by partition | Grows with distinct keys |
| Late Data | N/A | Filtered by watermark |
| Semantics | One-time join | Incremental join |
| Optimization | Static plan | Dynamic with watermark |
| Checkpointing | N/A | Required for fault tolerance |

### 6. HashedRelation Building and Integration

#### 6.1 HashedRelation Interface

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashedRelation.scala`

The interface (lines 42-123) abstracts hash table implementations:

```scala
sealed trait HashedRelation extends KnownSizeEstimation {
  def get(key: InternalRow): Iterator[InternalRow]
  def getValue(key: InternalRow): InternalRow  // For unique keys
  def getWithKeyIndex(key: InternalRow): Iterator[ValueRowWithKeyIndex]
  def keyIsUnique: Boolean
  def asReadOnlyCopy(): HashedRelation
  def close(): Unit
}
```

#### 6.2 Implementation Selection

**Factory Method** (lines 135-162):
```scala
def apply(
    input: Iterator[InternalRow],
    key: Seq[Expression],
    taskMemoryManager: TaskMemoryManager,
    isNullAware: Boolean,
    allowsNullKey: Boolean,
    ignoresDuplicatedKey: Boolean): HashedRelation = {

  if (!input.hasNext && !allowsNullKey) {
    EmptyHashedRelation
  } else if (key.length == 1 && key.head.dataType == LongType && !allowsNullKey) {
    LongHashedRelation(...)
  } else {
    UnsafeHashedRelation(...)
  }
}
```

**UnsafeHashedRelation**: General-purpose, uses `BytesToBytesMap`
**LongHashedRelation**: Optimized for single Long key
**EmptyHashedRelation**: Singleton for empty build sides

#### 6.3 Integration with Join Executors

**BroadcastHashJoinExec** (lines 186-199):
```scala
private def prepareBroadcast(ctx: CodegenContext): (Broadcast[HashedRelation], String) = {
  val broadcastRelation = buildPlan.executeBroadcast[HashedRelation]()
  val broadcast = ctx.addReferenceObj("broadcast", broadcastRelation)
  val relationTerm = ctx.addMutableState(clsName, "relation",
    v => s"$v = (($clsName) $broadcast.value()).asReadOnlyCopy();")
  (broadcastRelation, relationTerm)
}
```

**ShuffledHashJoinExec** (lines 103-122):
```scala
def buildHashedRelation(iter: Iterator[InternalRow]): HashedRelation = {
  val start = System.nanoTime()
  val relation = HashedRelation(
    iter, buildBoundKeys, taskMemoryManager = context.taskMemoryManager(),
    allowsNullKey = joinType == FullOuter || ...,
    ignoresDuplicatedKey = ignoreDuplicatedKey)
  buildTime += NANOSECONDS.toMillis(System.nanoTime() - start)
  context.addTaskCompletionListener[Unit](_ => relation.close())
  relation
}
```

### 7. JoinCodegenSupport Integration

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/JoinCodegenSupport.scala` (referenced in imports)

Whole-stage code generation provides 2-10× speedups by:

1. **Eliminating Virtual Calls**: Direct method invocation instead of polymorphism
2. **Reducing Serialization**: Operate on raw bytes in UnsafeRow format
3. **Fusing Operations**: Single generated method for join+filter+project

**Example Generated Code** (conceptual):
```java
while (streamedInput.hasNext()) {
  InternalRow streamedRow = streamedInput.next();
  // Inline key extraction
  long key = streamedRow.getLong(0);
  // Hash table lookup
  Iterator<InternalRow> matches = relation.get(key);
  while (matches.hasNext()) {
    InternalRow buildRow = matches.next();
    // Inline condition evaluation
    if (streamedRow.getInt(1) > buildRow.getInt(2)) {
      // Inline output projection
      output.setLong(0, key);
      output.setInt(1, streamedRow.getInt(1));
      numOutputRows++;
      consume(output);
    }
  }
}
```

**Configuration**:
- `spark.sql.codegen.wholeStage`: Enable/disable whole-stage codegen
- `spark.sql.codegen.maxFields`: Maximum fields before falling back to interpreted
- Type-specific configs for full outer, existence joins

### 8. Cost-Based Join Reordering

#### 8.1 CostBasedJoinReorder Entry Point

**File**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/CostBasedJoinReorder.scala`

The rule (lines 36-101) provides the entry point:

```scala
def apply(plan: LogicalPlan): LogicalPlan = {
  if (!conf.cboEnabled || !conf.joinReorderEnabled) {
    plan
  } else {
    val result = plan.transformDownWithPruning(_.containsPattern(INNER_LIKE_JOIN), ruleId) {
      case j @ Join(_, _, _: InnerLike, Some(cond), JoinHint.NONE) =>
        reorder(j, j.output)
```

Prerequisites:
- `spark.sql.cbo.enabled = true`
- `spark.sql.cbo.joinReorder.enabled = true`
- Inner-like join with condition
- No join hints present
- 3+ joinable items ≤ `spark.sql.cbo.joinReorder.dp.threshold` (default 12)

#### 8.2 JoinReorderDP Algorithm

The dynamic programming implementation (lines 143-381) follows the Selinger algorithm:

**Level-by-Level Construction**:
```scala
val foundPlans = mutable.Buffer[JoinPlanMap]({
  val joinPlanMap = new JoinPlanMap
  itemIndex.foreach { case (item, id) =>
    joinPlanMap.put(Set(id), JoinPlan(Set(id), item, ExpressionSet(), Cost(0, 0)))
  }
  joinPlanMap
})

while (foundPlans.size < items.length) {
  foundPlans += searchLevel(foundPlans.toSeq, conf, conditions, topOutputSet, filters)
}
```

**Level k construction** (lines 202-244):
- Try joining plans from level i and level k-i (0 ≤ i ≤ k/2)
- Prune cartesian products (no join conditions)
- Apply star-join filter
- Keep only lowest-cost plan for each item set

**Cost Model** (lines 370-379):
```scala
def betterThan(other: JoinPlan, conf: SQLConf): Boolean = {
  val relativeRows = BigDecimal(this.planCost.card) / BigDecimal(other.planCost.card)
  val relativeSize = BigDecimal(this.planCost.size) / BigDecimal(other.planCost.size)
  Math.pow(relativeRows, conf.joinReorderCardWeight) *
    Math.pow(relativeSize, 1 - conf.joinReorderCardWeight) < 1
}
```

Weighted geometric mean balances cardinality (default weight 0.7) and size (weight 0.3).

#### 8.3 Star Schema Detection

The filter (lines 404-496) optimizes star joins by constraining enumeration:

```scala
def starJoinFilter(
    oneSideJoinPlan: Set[Int],
    otherSideJoinPlan: Set[Int],
    filters: JoinGraphInfo): Boolean = {
  val join = oneSideJoinPlan.union(otherSideJoinPlan)
  starJoins.isEmpty || nonStarJoins.isEmpty ||
    join.subsetOf(starJoins) ||
    starJoins.subsetOf(join) ||
    join.subsetOf(nonStarJoins)
}
```

Allowed combinations:
1. Join is subset of star tables → Building star join
2. Star tables subset of join → Star join complete
3. Join is subset of non-star tables → Non-star join

This prevents mixing star and non-star tables until star join is built, leveraging referential integrity.

## Code References

### Core Join Selection
- **SparkStrategies.scala**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala`
  - Lines 181-425: `JoinSelection` strategy
  - Lines 238-329: Equi-join handling
  - Lines 351-420: Non-equi-join handling

### Exchange and Requirements
- **EnsureRequirements.scala**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala`
  - Lines 56-245: `ensureDistributionAndOrdering()`
  - Lines 373-390: `reorderJoinPredicates()`
  - Lines 436-643: Key-grouped partitioning compatibility

### Join Executors
- **BroadcastHashJoinExec.scala**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala`
  - Lines 40-247: Core implementation
- **ShuffledHashJoinExec.scala**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala`
  - Lines 38-685: Core implementation
  - Lines 140-360: Outer join handling
- **SortMergeJoinExec.scala**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/SortMergeJoinExec.scala`
  - Lines 39-1035: Core implementation
  - Lines 1063-1263: `SortMergeJoinScanner`

### Streaming Joins
- **StreamingSymmetricHashJoinExec.scala**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/operators/stateful/join/StreamingSymmetricHashJoinExec.scala`
  - Lines 133-928: Complete implementation
  - Lines 611-830: `OneSideHashJoiner`

### AQE Optimizations
- **OptimizeSkewedJoin.scala**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala`
  - Lines 56-246: Skew join optimization
- **DynamicJoinSelection.scala**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala`
  - Lines 38-128: Dynamic strategy selection
- **AQEOptimizer.scala**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AQEOptimizer.scala`
  - Lines 31-84: AQE optimizer batches

### Cost-Based Optimization
- **CostBasedJoinReorder.scala**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/CostBasedJoinReorder.scala`
  - Lines 36-101: Entry point
  - Lines 143-381: `JoinReorderDP` algorithm
  - Lines 404-496: Star schema filter

### Supporting Infrastructure
- **HashedRelation.scala**: `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashedRelation.scala`
  - Lines 42-123: Interface definition
  - Lines 135-162: Factory method

## Architecture Diagrams

```mermaid
graph TB
    A[Logical Plan<br/>Join Node] --> B{JoinSelection<br/>Strategy}
    B -->|Hints Present| C[Process Hints]
    B -->|No Hints| D[Cost-Based Selection]

    C --> E{Broadcast Hint?}
    E -->|Yes + Compatible| F[BroadcastHashJoin]
    E -->|No| G{Sort Merge Hint?}

    G -->|Yes + Sortable| H[SortMergeJoin]
    G -->|No| I{Shuffle Hash Hint?}

    I -->|Yes + Compatible| J[ShuffledHashJoin]
    I -->|No| K{Replicate Hint?}

    K -->|Yes + Inner| L[CartesianProduct]
    K -->|No| D

    D --> M{Broadcastable?}
    M -->|Yes| F
    M -->|No| N{Hash Buildable?}

    N -->|Yes + !preferSMJ| J
    N -->|No| O{Sortable?}

    O -->|Yes| H
    O -->|No| P{Inner?}

    P -->|Yes| L
    P -->|No| Q[BroadcastNestedLoopJoin]

    F --> R[EnsureRequirements]
    J --> R
    H --> R
    L --> R
    Q --> R

    R --> S{Broadcast<br/>Distribution?}
    S -->|Yes| T[Insert<br/>BroadcastExchange]
    S -->|No| U{Clustered<br/>Distribution?}

    U -->|Yes| V{Partitioning<br/>Compatible?}
    V -->|Yes + SPJ| W[Push Common<br/>Partitions]
    V -->|No| X[Insert<br/>ShuffleExchange]

    T --> Y[Physical Plan]
    W --> Y
    X --> Y

    Y --> Z{AQE Enabled?}
    Z -->|Yes| AA[Materialize<br/>QueryStages]
    Z -->|No| AB[Execute]

    AA --> AC{Runtime<br/>Statistics}
    AC --> AD{Many Empty<br/>Partitions?}
    AD -->|Yes| AE[DynamicJoinSelection<br/>Demote Broadcast]
    AD -->|No| AF{Skewed<br/>Partitions?}

    AF -->|Yes| AG[OptimizeSkewedJoin<br/>Split Partitions]
    AF -->|No| AB

    AE --> AB
    AG --> AB

    style A fill:#e1f5ff
    style B fill:#fff4e1
    style R fill:#f0e1ff
    style Z fill:#ffe1e1
    style AB fill:#e1ffe1
```

```mermaid
graph TB
    subgraph "Batch Join Execution"
        A1[Input RDD Left] --> B1[Build Side]
        A2[Input RDD Right] --> C1[Stream Side]

        B1 --> D1{Join Type}
        D1 -->|Broadcast| E1[Broadcast<br/>HashedRelation]
        D1 -->|Shuffle| F1[Build Local<br/>HashedRelation]

        E1 --> G1[Stream Task]
        F1 --> H1[Join Task<br/>zipPartitions]
        C1 --> G1
        C1 --> H1

        G1 --> I1[Hash Probe<br/>& Filter]
        H1 --> I1

        I1 --> J1[Output RDD]
    end

    subgraph "Streaming Join Execution"
        A3[Left Stream<br/>Batch N] --> B3[Left Joiner]
        A4[Right Stream<br/>Batch N] --> C3[Right Joiner]

        B3 --> D3{Late Data?}
        D3 -->|No| E3[Filter by Watermark]
        D3 -->|Yes| F3[Drop Row]

        E3 --> G3[Probe Right State]
        G3 --> H3[Generate Matches]

        H3 --> I3{Should Store?}
        I3 -->|Yes| J3[Add to Left State]
        I3 -->|No| K3[Skip]

        C3 --> L3[Probe Left State]
        L3 --> M3[Generate Matches]
        M3 --> N3[Add to Right State]

        J3 --> O3[Remove Old State<br/>by Watermark]
        N3 --> O3

        O3 --> P3{Outer Join?}
        P3 -->|Yes| Q3[Generate Unmatched<br/>with Nulls]
        P3 -->|No| R3[Output Matches]

        Q3 --> R3
        R3 --> S3[Commit State<br/>to Checkpoint]

        S3 --> T3[State Store<br/>for Batch N+1]
    end

    style E1 fill:#ffe1e1
    style F1 fill:#ffe1e1
    style G3 fill:#e1ffe1
    style J3 fill:#e1e1ff
    style O3 fill:#ffe1f0
    style S3 fill:#fff4e1
```

```mermaid
graph LR
    subgraph "Cost-Based Join Reordering"
        A[Items:<br/>A, B, C, D] --> B[Level 0<br/>Single Items]
        B --> C{Statistics<br/>Available?}
        C -->|No| Z[Keep Original<br/>Order]
        C -->|Yes| D[Level 1<br/>2-way Joins]

        D --> E[A⋈B<br/>Cost: 100]
        D --> F[B⋈C<br/>Cost: 50]
        D --> G[C⋈D<br/>Cost: 80]

        E --> H[Level 2<br/>3-way Joins]
        F --> H
        G --> H

        H --> I[AB⋈C<br/>Cost: 150]
        H --> J[BC⋈D<br/>Cost: 130]
        H --> K[A⋈BC<br/>Cost: 120]

        I --> L[Level 3<br/>4-way Join]
        J --> L
        K --> L

        L --> M[ABC⋈D<br/>Cost: 200]
        L --> N[AB⋈CD<br/>Cost: 280]
        L --> O[A⋈BCD<br/>Cost: 190]

        M --> P{Best Cost?}
        N --> P
        O --> P

        P -->|A⋈BCD| Q[Final Plan]
    end

    style C fill:#fff4e1
    style P fill:#e1ffe1
    style Q fill:#ffe1e1
```

## Summary

Apache Spark's join handling represents a masterclass in query optimization, balancing multiple competing objectives:

1. **Performance**: Five specialized join algorithms optimized for different data characteristics
2. **Correctness**: Comprehensive validation of join type compatibility and build-side constraints
3. **Adaptability**: Runtime optimization through AQE based on actual data statistics
4. **Scalability**: Support for both batch and streaming with appropriate state management
5. **Usability**: Rich hint system allowing expert users to override heuristics

The architecture demonstrates several key design principles:
- **Separation of concerns**: Logical planning, physical planning, and execution are clearly delineated
- **Extensibility**: New join algorithms can be added by implementing standard interfaces
- **Optimization layers**: Multiple optimization passes (logical, physical, adaptive) each address different concerns
- **Fault tolerance**: Streaming joins integrate seamlessly with Spark's checkpoint mechanism

This comprehensive system enables Spark to efficiently process joins across widely varying data sizes, skew patterns, and join semantics, making it suitable for both ad-hoc analytics and production streaming pipelines.
