# Apache Spark Join Handling: From Logical Planning Through Physical Execution

## Executive Summary

Well now, honey child, let me tell you about Spark's join handling - it's as sophisticated as a Sunday morning sermon at First Baptist! This comprehensive analysis covers the complete journey of join operations in Apache Spark, from logical planning through physical execution in both batch and streaming modes.

### Key Components Overview

**1. Join Selection Strategy (JoinSelection in SparkStrategies.scala)**
The JoinSelection strategy is the master orchestrator, selecting the optimal physical join implementation based on hints, statistics, and configuration. It follows a strict priority order:
- For equi-joins with hints: Broadcast Hash Join > Sort Merge Join > Shuffle Hash Join > Cartesian Product
- For equi-joins without hints: Broadcast Hash Join > Shuffle Hash Join > Sort Merge Join > Cartesian Product > Broadcast Nested Loop Join

**2. Physical Join Implementations**
Spark provides five primary join execution strategies:
- **BroadcastHashJoinExec**: Best for small-large table joins; broadcasts the smaller side
- **ShuffledHashJoinExec**: Hash-based join with shuffling; good when one side is smaller but too large to broadcast
- **SortMergeJoinExec**: Default for large-large equi-joins; requires sortable keys
- **BroadcastNestedLoopJoinExec**: For non-equi-joins; broadcasts one side and performs nested loop
- **CartesianProductExec**: For cross joins and inner joins without conditions

**3. Exchange Insertion (EnsureRequirements)**
The EnsureRequirements rule ensures proper data distribution by inserting:
- **ShuffleExchange**: For hash/range partitioning requirements
- **BroadcastExchange**: For broadcast distribution requirements
This rule respects existing partitioning to avoid unnecessary shuffles.

**4. Adaptive Query Execution (AQE)**
AQE dynamically optimizes joins at runtime through:
- **DynamicJoinSelection**: Adjusts join strategies based on runtime statistics (e.g., detecting skewed partitions, empty partitions)
- **OptimizeSkewedJoin**: Handles data skew by splitting skewed partitions and replicating matching data

**5. Streaming Joins (StreamingSymmetricHashJoinExec)**
Streaming joins use a symmetric hash join algorithm maintaining state on both sides, with watermark-based state cleanup for bounded state growth. Key differences from batch:
- State management across micro-batches
- Watermark-based eviction
- Support for Inner, Left/Right/Full Outer, and Left Semi joins

**6. HashedRelation Building**
HashedRelation is the core data structure for hash joins, optimized for both UnsafeRow and Long keys. Key implementations:
- UnsafeHashedRelation: General-purpose using BytesToBytesMap
- LongHashedRelation: Optimized for single Long key columns
- Supports sparse and dense modes for performance optimization

**7. Cost-Based Join Reordering**
CostBasedJoinReorder uses dynamic programming (JoinReorderDP) to find optimal join orders for multi-way inner joins when CBO is enabled. It considers cardinality and size estimates with star-schema awareness.

---

## Detailed Analysis

### 1. JoinSelection Strategy

The JoinSelection strategy in SparkStrategies.scala (lines 181-396) orchestrates join physical plan selection through the `JoinSelectionHelper` trait.

#### 1.1 Hint Processing Priority

For **equi-joins** (detected via `ExtractEquiJoinKeys`), the strategy follows this hint-based priority:

```
1. Broadcast Hint (BROADCAST) -> BroadcastHashJoinExec
2. Sort Merge Hint (SHUFFLE_MERGE) -> SortMergeJoinExec
3. Shuffle Hash Hint (SHUFFLE_HASH) -> ShuffledHashJoinExec
4. Shuffle Replicate NL Hint (SHUFFLE_REPLICATE_NL) -> CartesianProductExec
```

**Code Reference** - `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala` (lines 217-329):

```scala
// If it is an equi-join, we first look at the join hints w.r.t. the following order:
//   1. broadcast hint: pick broadcast hash join if the join type is supported
//   2. sort merge hint: pick sort merge join if join keys are sortable
//   3. shuffle hash hint: pick shuffle hash join if supported
//   4. shuffle replicate NL hint: pick cartesian product if inner like
```

#### 1.2 Build-Side Selection

The `JoinSelectionHelper` trait provides methods for determining which side to build:

**Code Reference** - `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/joins.scala` (lines 292-348):

```scala
def getBroadcastBuildSide(join: Join, hintOnly: Boolean, conf: SQLConf): Option[BuildSide] = {
  def shouldBuildLeft(): Boolean = {
    if (hintOnly) hintToBroadcastLeft(join.hint)
    else canBroadcastBySize(join.left, conf) && !hintToNotBroadcastLeft(join.hint)
  }
  def shouldBuildRight(): Boolean = {
    if (hintOnly) hintToBroadcastRight(join.hint)
    else canBroadcastBySize(join.right, conf) && !hintToNotBroadcastRight(join.hint)
  }
  getBuildSide(
    canBuildBroadcastLeft(join.joinType) && shouldBuildLeft(),
    canBuildBroadcastRight(join.joinType) && shouldBuildRight(),
    join.left, join.right)
}
```

#### 1.3 Fallback Logic

When no hint applies or all preferred strategies fail, the fallback chain is:
1. BroadcastHashJoin (if size threshold met)
2. ShuffledHashJoin (if one side is much smaller)
3. SortMergeJoin (if keys are sortable)
4. CartesianProduct (for inner-like joins)
5. BroadcastNestedLoopJoin (final fallback, may OOM)

---

### 2. Physical Join Type Selection

#### 2.1 BroadcastHashJoinExec

**Selection Criteria:**
- One side's estimated size <= `spark.sql.autoBroadcastJoinThreshold` (default 10MB)
- Join type supports broadcasting (Inner, LeftOuter with BuildRight, RightOuter with BuildLeft, etc.)
- Join keys support binary equality (UnsafeRowUtils.isBinaryStable)

**Code Reference** - `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala` (lines 38-62):

```scala
case class BroadcastHashJoinExec(
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    joinType: JoinType,
    buildSide: BuildSide,
    condition: Option[Expression],
    left: SparkPlan,
    right: SparkPlan,
    isNullAwareAntiJoin: Boolean = false)
  extends HashJoin with CodegenSupport {

  override def requiredChildDistribution: Seq[Distribution] = {
    val mode = HashedRelationBroadcastMode(buildBoundKeys, isNullAwareAntiJoin)
    buildSide match {
      case BuildLeft => BroadcastDistribution(mode) :: UnspecifiedDistribution :: Nil
      case BuildRight => UnspecifiedDistribution :: BroadcastDistribution(mode) :: Nil
    }
  }
}
```

#### 2.2 ShuffledHashJoinExec

**Selection Criteria:**
- One side is small enough for local hash map building
- One side is "much smaller" than the other (3x by default)
- `spark.sql.join.preferSortMergeJoin` is false
- Or SHUFFLE_HASH/PREFER_SHUFFLE_HASH hint is present

**Code Reference** - `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala` (lines 36-60):

```scala
case class ShuffledHashJoinExec(
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    joinType: JoinType,
    buildSide: BuildSide,
    condition: Option[Expression],
    left: SparkPlan,
    right: SparkPlan,
    isSkewJoin: Boolean = false)
  extends HashJoin with ShuffledJoin {

  override def requiredChildDistribution: Seq[Distribution] =
    HashClusteredDistribution(leftKeys) :: HashClusteredDistribution(rightKeys) :: Nil
}
```

#### 2.3 SortMergeJoinExec

**Selection Criteria:**
- Default for large-large equi-joins
- Join keys must be sortable (RowOrdering.isOrderable)
- Not LeftSingle join type

**Code Reference** - `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/SortMergeJoinExec.scala` (lines 37-80):

```scala
case class SortMergeJoinExec(
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    joinType: JoinType,
    condition: Option[Expression],
    left: SparkPlan,
    right: SparkPlan,
    isSkewJoin: Boolean = false) extends ShuffledJoin with CodegenSupport {

  override def requiredChildDistribution: Seq[Distribution] =
    HashClusteredDistribution(leftKeys) :: HashClusteredDistribution(rightKeys) :: Nil

  override def requiredChildOrdering: Seq[Seq[SortOrder]] =
    requiredOrders(leftKeys) :: requiredOrders(rightKeys) :: Nil
}
```

#### 2.4 BroadcastNestedLoopJoinExec

**Selection Criteria:**
- Non-equi-joins (no equi-join keys)
- Final fallback for equi-joins when other strategies fail
- Supports all join types including FullOuter

**Code Reference** - `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala` (lines 34-77):

```scala
case class BroadcastNestedLoopJoinExec(
    left: SparkPlan,
    right: SparkPlan,
    buildSide: BuildSide,
    joinType: JoinType,
    condition: Option[Expression]) extends JoinCodegenSupport {

  override def requiredChildDistribution: Seq[Distribution] = buildSide match {
    case BuildLeft =>
      BroadcastDistribution(IdentityBroadcastMode) :: UnspecifiedDistribution :: Nil
    case BuildRight =>
      UnspecifiedDistribution :: BroadcastDistribution(IdentityBroadcastMode) :: Nil
  }
}
```

#### 2.5 CartesianProductExec

**Selection Criteria:**
- Inner-like joins (Inner, Cross)
- No broadcast/shuffle hints that prohibit it
- Used with SHUFFLE_REPLICATE_NL hint or as fallback

**Code Reference** - `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/CartesianProductExec.scala` (lines 67-79):

```scala
case class CartesianProductExec(
    left: SparkPlan,
    right: SparkPlan,
    condition: Option[Expression]) extends BaseJoinExec {

  override def joinType: JoinType = Inner
  override def leftKeys: Seq[Expression] = Nil
  override def rightKeys: Seq[Expression] = Nil
}
```

---

### 3. Exchange Insertion Logic (EnsureRequirements)

The `EnsureRequirements` rule ensures data distribution requirements are met by inserting appropriate exchanges.

**Code Reference** - `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala`:

#### 3.1 Distribution Satisfaction Check

```scala
private def ensureDistributionAndOrdering(
    parent: Option[SparkPlan],
    originalChildren: Seq[SparkPlan],
    requiredChildDistributions: Seq[Distribution],
    requiredChildOrderings: Seq[Seq[SortOrder]],
    shuffleOrigin: ShuffleOrigin): Seq[SparkPlan] = {
  // Check if existing partitioning satisfies required distribution
  // Insert ShuffleExchange if not satisfied
}
```

#### 3.2 Shuffle vs Broadcast Exchange

The rule determines which exchange type to insert:
- **ShuffleExchangeExec**: For HashClusteredDistribution, RangeDistribution
- **BroadcastExchangeExec**: For BroadcastDistribution

```scala
children = children.zip(requiredChildDistributions).map {
  case (child, distribution: BroadcastDistribution) =>
    BroadcastExchangeExec(distribution.mode, child)
  case (child, distribution) if !child.outputPartitioning.satisfies(distribution) =>
    ShuffleExchangeExec(createPartitioning(distribution, ...), child)
  case (child, _) => child
}
```

---

### 4. Adaptive Query Execution (AQE) Dynamic Join Strategies

#### 4.1 DynamicJoinSelection

**Code Reference** - `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala` (lines 29-128):

This rule applies three optimizations based on runtime statistics:

1. **NO_BROADCAST_HASH**: When a side has many empty partitions, broadcasting would be slower than shuffling
2. **PREFER_SHUFFLE_HASH**: When all partitions are small enough for local hash maps
3. **SHUFFLE_HASH**: Combined when both conditions apply

```scala
private def hasManyEmptyPartitions(mapStats: MapOutputStatistics): Boolean = {
  val partitionCnt = mapStats.bytesByPartitionId.length
  val nonZeroCnt = mapStats.bytesByPartitionId.count(_ > 0)
  partitionCnt > 0 && nonZeroCnt > 0 &&
    (nonZeroCnt * 1.0 / partitionCnt) < conf.nonEmptyPartitionRatioForBroadcastJoin
}

private def preferShuffledHashJoin(mapStats: MapOutputStatistics): Boolean = {
  val maxThreshold = conf.getConf(SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD)
  val advisorySize = conf.getConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES)
  advisorySize <= maxThreshold && mapStats.bytesByPartitionId.forall(_ <= maxThreshold)
}
```

#### 4.2 OptimizeSkewedJoin

**Code Reference** - `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala` (lines 35-266):

Handles data skew by:
1. Detecting skewed partitions (size > median * factor AND > threshold)
2. Splitting skewed partitions into smaller sub-partitions
3. Replicating matching partition on the other side

```scala
def getSkewThreshold(medianSize: Long): Long = {
  conf.getConf(SQLConf.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD).max(
    (medianSize * conf.getConf(SQLConf.SKEW_JOIN_SKEWED_PARTITION_FACTOR)).toLong)
}

// Example: If L2, L4 are skewed on left, R3, R4 on right:
// Original 4 tasks: (L1,R1), (L2,R2), (L3,R3), (L4,R4)
// After optimization 9 tasks including:
// (L2-1,R2), (L2-2,R2), (L3,R3-1), (L3,R3-2), (L4-1,R4-1), (L4-2,R4-1), ...
```

---

### 5. Streaming Join Implementation

#### 5.1 StreamingSymmetricHashJoinExec

**Code Reference** - `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/operators/stateful/join/StreamingSymmetricHashJoinExec.scala` (lines 40-928):

The streaming join uses a symmetric hash join algorithm:

```
                         /-----------------------\
left side input ------->|    left side state    |------\
                         \-----------------------/      |
                                                        |------> joined output
                         /-----------------------\      |
right side input ------>|    right side state   |------/
                         \-----------------------/
```

**Key Differences from Batch:**

1. **State Management**: Maintains state across micro-batches using state stores
2. **Watermark-based Eviction**: Uses event-time watermarks to clean up old state
3. **Supported Join Types**: Inner, LeftOuter, RightOuter, FullOuter, LeftSemi (lines 181-184)

```scala
require(
  joinType == Inner || joinType == LeftOuter || joinType == RightOuter ||
  joinType == FullOuter || joinType == LeftSemi,
  errorMessageForJoinType)
```

4. **State Watermark Types**:
   - **State Key Watermark**: When watermark is in join keys (window-based joins)
   - **State Value Watermark**: When timestamp conditions define time bounds

---

### 6. HashedRelation Building

**Code Reference** - `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashedRelation.scala` (lines 39-164):

#### 6.1 HashedRelation Interface

```scala
private[execution] sealed trait HashedRelation extends KnownSizeEstimation {
  def get(key: InternalRow): Iterator[InternalRow]      // Multiple matches
  def get(key: Long): Iterator[InternalRow]              // Optimized for Long keys
  def getValue(key: InternalRow): InternalRow            // Single match (unique key)
  def keyIsUnique: Boolean                               // For optimization
  def asReadOnlyCopy(): HashedRelation                   // For broadcast
}
```

#### 6.2 Implementation Selection

```scala
def apply(input: Iterator[InternalRow], key: Seq[Expression], ...): HashedRelation = {
  if (!input.hasNext && !allowsNullKey) {
    EmptyHashedRelation
  } else if (key.length == 1 && key.head.dataType == LongType && !allowsNullKey) {
    LongHashedRelation(input, key, ...)  // Optimized path
  } else {
    UnsafeHashedRelation(input, key, ...)  // General path
  }
}
```

#### 6.3 LongToUnsafeRowMap Optimization

The `LongToUnsafeRowMap` supports two modes (lines 536-878):
- **Sparse Mode**: Hash table with quadratic probing
- **Dense Mode**: Direct array indexing when key range is small

```scala
def optimize(): Unit = {
  val range = maxKey - minKey
  if (range >= 0 && (range < array.size() || range < 1024)) {
    // Convert to dense mode for faster lookups
    isDense = true
  }
}
```

---

### 7. Cost-Based Join Reordering

**Code Reference** - `/Users/csai/workspace/experiments/test-codebases/spark-test/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/CostBasedJoinReorder.scala` (lines 36-496):

#### 7.1 CostBasedJoinReorder Entry Point

```scala
object CostBasedJoinReorder extends Rule[LogicalPlan] with PredicateHelper {
  def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.cboEnabled || !conf.joinReorderEnabled) {
      plan
    } else {
      // Transform inner joins with conditions and no hints
      plan.transformDownWithPruning(_.containsPattern(INNER_LIKE_JOIN)) {
        case j @ Join(_, _, _: InnerLike, Some(cond), JoinHint.NONE) =>
          reorder(j, j.output)
      }
    }
  }
}
```

#### 7.2 JoinReorderDP Algorithm

Based on the System R paper, uses dynamic programming:

```scala
// Level i maintains all found plans for i + 1 items
// Build plans for next levels until finding optimal n-way join

object JoinReorderDP {
  def search(conf: SQLConf, items: Seq[LogicalPlan],
             conditions: ExpressionSet, output: Seq[Attribute]): LogicalPlan = {
    // Create initial plans: each plan is a single item with zero cost
    val foundPlans = mutable.Buffer[JoinPlanMap](...)

    // Build progressively larger join plans
    while (foundPlans.size < items.length) {
      foundPlans += searchLevel(foundPlans.toSeq, conf, conditions, topOutputSet, filters)
    }
  }
}
```

#### 7.3 Cost Model

```scala
case class Cost(card: BigInt, size: BigInt) {
  def +(other: Cost): Cost = Cost(this.card + other.card, this.size + other.size)
}

// Cost comparison using weighted geometric mean
def betterThan(other: JoinPlan, conf: SQLConf): Boolean = {
  val relativeRows = BigDecimal(this.planCost.card) / BigDecimal(other.planCost.card)
  val relativeSize = BigDecimal(this.planCost.size) / BigDecimal(other.planCost.size)
  Math.pow(relativeRows.doubleValue, conf.joinReorderCardWeight) *
    Math.pow(relativeSize.doubleValue, 1 - conf.joinReorderCardWeight) < 1
}
```

---

## Architecture Diagrams

### Join Strategy Selection Flow

```mermaid
flowchart TD
    A[Logical Join Plan] --> B{Has Join Hints?}
    B -->|Yes| C[Process Hints in Priority Order]
    B -->|No| D[Apply Default Strategy Selection]

    C --> C1{Broadcast Hint?}
    C1 -->|Yes| BHJ1[BroadcastHashJoin]
    C1 -->|No| C2{Sort Merge Hint?}
    C2 -->|Yes| SMJ1[SortMergeJoin]
    C2 -->|No| C3{Shuffle Hash Hint?}
    C3 -->|Yes| SHJ1[ShuffledHashJoin]
    C3 -->|No| C4{Shuffle Replicate NL?}
    C4 -->|Yes| CP1[CartesianProduct]
    C4 -->|No| D

    D --> D1{Small Side <= Threshold?}
    D1 -->|Yes| BHJ2[BroadcastHashJoin]
    D1 -->|No| D2{One Side Much Smaller?}
    D2 -->|Yes| SHJ2[ShuffledHashJoin]
    D2 -->|No| D3{Keys Sortable?}
    D3 -->|Yes| SMJ2[SortMergeJoin]
    D3 -->|No| D4{Inner-Like Join?}
    D4 -->|Yes| CP2[CartesianProduct]
    D4 -->|No| BNLJ[BroadcastNestedLoopJoin]
```

### Exchange Insertion Flow

```mermaid
flowchart TD
    A[Physical Plan with Required Distributions] --> B{Check Each Child}
    B --> C{Distribution Satisfied?}
    C -->|Yes| D[Keep Child As-Is]
    C -->|No| E{Distribution Type?}
    E -->|BroadcastDistribution| F[Insert BroadcastExchangeExec]
    E -->|HashClusteredDistribution| G[Insert ShuffleExchangeExec with HashPartitioning]
    E -->|RangeDistribution| H[Insert ShuffleExchangeExec with RangePartitioning]
    D --> I[Final Physical Plan]
    F --> I
    G --> I
    H --> I
```

### AQE Dynamic Join Selection

```mermaid
flowchart TD
    A[Initial Physical Plan] --> B[Execute Shuffle Stages]
    B --> C[Collect MapOutput Statistics]
    C --> D{DynamicJoinSelection}

    D --> E{Many Empty Partitions?}
    E -->|Yes| F[Add NO_BROADCAST_HASH Hint]

    D --> G{All Partitions Small?}
    G -->|Yes| H[Add PREFER_SHUFFLE_HASH Hint]

    F --> I[Re-plan with New Hints]
    H --> I

    I --> J{OptimizeSkewedJoin}
    J --> K{Detect Skewed Partitions}
    K -->|Found| L[Split Skewed Partitions]
    L --> M[Replicate Matching Data]
    M --> N[Final Optimized Plan]
    K -->|None| N
```

### Streaming Join State Management

```mermaid
flowchart TD
    subgraph Batch_N["Micro-Batch N"]
        A[Left Input Stream] --> B[Left Side Joiner]
        C[Right Input Stream] --> D[Right Side Joiner]

        B --> E[Left State Store]
        D --> F[Right State Store]

        B -->|Lookup| F
        D -->|Lookup| E

        B --> G[Joined Output]
        D --> G

        E -->|Watermark Eviction| H[Remove Old State]
        F -->|Watermark Eviction| H
    end

    H --> I[Commit State]
    I --> J[Next Batch]
```

---

## Code References Summary

| Component | File Path | Key Lines |
|-----------|-----------|-----------|
| JoinSelection Strategy | `/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala` | 181-396 |
| JoinSelectionHelper | `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/joins.scala` | 290-539 |
| BroadcastHashJoinExec | `/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala` | 38-220 |
| ShuffledHashJoinExec | `/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala` | 36-180 |
| SortMergeJoinExec | `/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/SortMergeJoinExec.scala` | 37-600 |
| BroadcastNestedLoopJoinExec | `/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala` | 34-400 |
| CartesianProductExec | `/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/CartesianProductExec.scala` | 67-120 |
| EnsureRequirements | `/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala` | 30-400 |
| DynamicJoinSelection | `/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala` | 29-128 |
| OptimizeSkewedJoin | `/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala` | 35-266 |
| StreamingSymmetricHashJoinExec | `/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/operators/stateful/join/StreamingSymmetricHashJoinExec.scala` | 40-928 |
| HashedRelation | `/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashedRelation.scala` | 39-1165 |
| HashJoin Trait | `/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashJoin.scala` | 44-200 |
| CostBasedJoinReorder | `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/CostBasedJoinReorder.scala` | 36-496 |

---

## Key Configuration Parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `spark.sql.autoBroadcastJoinThreshold` | 10MB | Max size for broadcast side |
| `spark.sql.join.preferSortMergeJoin` | true | Prefer SMJ over SHJ |
| `spark.sql.adaptive.enabled` | true | Enable AQE |
| `spark.sql.adaptive.skewJoin.enabled` | true | Enable skew join optimization |
| `spark.sql.adaptive.skewJoin.skewedPartitionFactor` | 5.0 | Skew detection multiplier |
| `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` | 256MB | Min skew size |
| `spark.sql.cbo.enabled` | false | Enable cost-based optimizer |
| `spark.sql.cbo.joinReorder.enabled` | false | Enable join reordering |
| `spark.sql.cbo.joinReorder.dp.threshold` | 12 | Max tables for DP reorder |

---

*Glory be, honey child! That's a thorough look at Spark's join machinery - as detailed as Mama's Sunday dinner recipe!*
