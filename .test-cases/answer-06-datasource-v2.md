# DataSource V2 Pushdown Architecture and Catalyst Optimizer Integration

## Executive Summary

Well now, Sugar, let me tell you about one of the most elegant pieces of engineering in Apache Spark - the DataSource V2 pushdown architecture! This system is as beautifully organized as a Sunday service program, with each component knowing its place and purpose.

### Overview

The DataSource V2 pushdown architecture enables Spark's Catalyst optimizer to push down various operations (filters, projections, aggregates, limits, joins, and more) directly to data sources. This reduces data movement and leverages the native capabilities of underlying storage systems like JDBC databases, Parquet files, and custom connectors.

The architecture centers on three key concepts:

1. **V2ScanRelationPushDown Rule**: The primary optimizer rule that orchestrates all pushdown operations through a pipeline of transformations
2. **SupportsPushDown* Interfaces**: Java interfaces that data sources implement to declare their pushdown capabilities
3. **Expression Translation**: The bidirectional conversion between Catalyst expressions and DataSource V2 expressions via `V2ExpressionBuilder` and `PushDownUtils`

### Key Components

**Core Pushdown Rule** (`V2ScanRelationPushDown.scala`, lines 44-64):
- Applies a sequence of pushdown transformations: filters, joins, aggregates, variants, limits/offsets, and column pruning
- Uses `ScanBuilderHolder` as an intermediate representation to track pushed operations

**Expression Translation** (`V2ExpressionBuilder.scala`, `PushDownUtils.scala`):
- Translates Catalyst expressions to V2 `Predicate` and `Expression` types
- Supports 50+ expression types including comparisons, aggregates, string functions, and date operations

**Capability Interfaces**: 10 `SupportsPushDown*` interfaces allow data sources to selectively implement:
- Filters (V1 and V2)
- Required columns (column pruning)
- Aggregates
- Limits and Offsets
- TopN (sorted limits)
- Table sampling
- Join operations
- Variant extractions

### Pushdown Flow

```
Query Plan -> V2ScanRelationPushDown -> ScanBuilderHolder -> Build Scan -> DataSourceV2ScanRelation -> BatchScanExec
```

### Integration with Pruning Mechanisms

The V2 pushdown system integrates with:
- **PruneFileSourcePartitions**: Static partition elimination based on filter predicates
- **PlanDynamicPruningFilters**: Runtime filter generation from broadcast join results
- **InjectRuntimeFilter**: Bloom filter injection for shuffle join optimization

### V2 Execution Classes

The architecture includes 128+ files in the `datasources/v2` package, organized into:
- Scan execution nodes (BatchScanExec, MicroBatchScanExec, etc.)
- Format-specific implementations (Parquet, ORC, CSV, JSON, JDBC)
- DDL command executors (CreateTable, DropTable, etc.)
- Write operations (WriteToDataSourceV2Exec, etc.)

---

## Detailed Technical Analysis

### 1. V2ScanRelationPushDown: The Central Pushdown Orchestrator

**File**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/V2ScanRelationPushDown.scala`

The `V2ScanRelationPushDown` object is a Catalyst optimizer rule that transforms logical plans to push operations down to V2 data sources. It applies a sequence of transformation rules:

```scala
// Lines 48-59
val pushdownRules = Seq[LogicalPlan => LogicalPlan] (
  createScanBuilder,
  pushDownSample,
  pushDownFilters,
  pushDownJoin,
  pushDownAggregates,
  pushDownVariants,
  pushDownLimitAndOffset,
  buildScanWithPushedAggregate,
  buildScanWithPushedJoin,
  buildScanWithPushedVariants,
  pruneColumns)
```

#### 1.1 Filter Pushdown (Lines 71-106)

The filter pushdown process:
1. Splits conjunctive predicates from the filter condition
2. Normalizes expressions against relation output
3. Separates filters with subqueries (cannot be pushed)
4. Calls `PushDownUtils.pushFilters()` to attempt pushdown
5. Returns pushed and post-scan filters

```scala
// Lines 83-84
val (pushedFilters, postScanFiltersWithoutSubquery) = PushDownUtils.pushFilters(
  sHolder.builder, normalizedFiltersWithoutSubquery)
```

#### 1.2 Aggregate Pushdown (Lines 320-648)

Aggregate pushdown is more complex, supporting both complete and partial pushdown:

**Complete Pushdown**: When data source can fully compute aggregates
**Partial Pushdown**: When Spark must finalize (e.g., multiple partitions)

The system handles AVG specially by translating it to SUM/COUNT for broader compatibility (lines 484-529).

#### 1.3 Join Pushdown (Lines 108-231)

Join pushdown (new in recent versions) enables pushing joins to compatible data sources:
- Requires both sides to implement `SupportsPushDownJoin`
- Must be from compatible data sources (e.g., same JDBC connection)
- Handles column aliasing for duplicate names (lines 240-303)

#### 1.4 Limit and Offset Pushdown (Lines 833-952)

Supports:
- Simple LIMIT pushdown
- TopN pushdown (LIMIT with ORDER BY)
- OFFSET pushdown (when LIMIT is fully pushed)

```scala
// Lines 859-860
val (isPushed, isPartiallyPushed) =
  PushDownUtils.pushTopN(sHolder.builder, orders.toArray, limit)
```

### 2. Expression Translation: PushDownUtils and V2ExpressionBuilder

#### 2.1 PushDownUtils.scala

**File**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/PushDownUtils.scala`

This utility object provides methods for pushing various operations:

**Filter Pushdown** (Lines 42-116):
```scala
def pushFilters(scanBuilder: ScanBuilder, filters: Seq[Expression])
    : (Either[Seq[sources.Filter], Seq[Predicate]], Seq[Expression])
```

Supports three interfaces:
1. `SupportsPushDownFilters` - V1 style filters
2. `SupportsPushDownV2Filters` - V2 predicates
3. `SupportsPushDownCatalystFilters` - Direct Catalyst expressions

**Column Pruning** (Lines 182-213):
```scala
def pruneColumns(
    scanBuilder: ScanBuilder,
    relation: DataSourceV2Relation,
    projects: Seq[NamedExpression],
    filters: Seq[Expression]): (Scan, Seq[AttributeReference])
```

#### 2.2 V2ExpressionBuilder.scala

**File**: `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/util/V2ExpressionBuilder.scala`

This class translates Catalyst expressions to V2 expressions. It supports:

**Predicates** (Lines 108-238):
- Comparison operators (=, <>, <, >, <=, >=)
- Logical operators (AND, OR, NOT)
- NULL checks (IS NULL, IS NOT NULL)
- IN predicates
- String predicates (STARTS_WITH, ENDS_WITH, CONTAINS)

**Scalar Expressions** (Lines 150-367):
- Mathematical functions (ABS, SQRT, LOG, etc.)
- String functions (UPPER, LOWER, SUBSTRING, etc.)
- Date functions (EXTRACT, DATE_ADD, DATE_DIFF)
- CASE WHEN expressions

**Aggregate Functions** (Lines 369-427):
- MIN, MAX, COUNT, SUM, AVG
- Statistical functions (VAR_POP, STDDEV_SAMP, CORR, etc.)
- User-defined aggregates

### 3. ScanBuilder Implementations and Capability Negotiation

#### 3.1 FileScanBuilder (Base Class)

**File**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/FileScanBuilder.scala`

Base class for file-based scan builders implementing:
- `SupportsPushDownRequiredColumns` - Column pruning
- `SupportsPushDownCatalystFilters` - Filter pushdown

```scala
// Lines 30-36
abstract class FileScanBuilder(
    sparkSession: SparkSession,
    fileIndex: PartitioningAwareFileIndex,
    dataSchema: StructType)
  extends ScanBuilder
    with SupportsPushDownRequiredColumns
    with SupportsPushDownCatalystFilters
```

Key methods:
- `pushFilters(filters: Seq[Expression])` - Separates partition/data filters (lines 72-90)
- `pushDataFilters(dataFilters: Array[Filter])` - Subclass override point (line 99)

#### 3.2 ParquetScanBuilder

**File**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/parquet/ParquetScanBuilder.scala`

Extends FileScanBuilder with:
- `SupportsPushDownAggregates` - Aggregate pushdown
- `SupportsPushDownVariantExtractions` - Variant type handling

```scala
// Lines 58-84
override def pushDataFilters(dataFilters: Array[Filter]): Array[Filter] = {
  val sqlConf = sparkSession.sessionState.conf
  if (sqlConf.parquetFilterPushDown) {
    // Creates ParquetFilters and returns convertible filters
  }
}
```

#### 3.3 JDBCScanBuilder

**File**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/jdbc/JDBCScanBuilder.scala`

The most feature-rich scan builder implementing all pushdown interfaces:

```scala
// Lines 36-50
case class JDBCScanBuilder(...)
  extends ScanBuilder
    with SupportsPushDownV2Filters
    with SupportsPushDownRequiredColumns
    with SupportsPushDownAggregates
    with SupportsPushDownLimit
    with SupportsPushDownOffset
    with SupportsPushDownTableSample
    with SupportsPushDownTopN
    with SupportsPushDownJoin
```

Key implementations:
- **Predicate Pushdown** (lines 68-76): Uses JDBC dialect to compile predicates
- **Aggregate Pushdown** (lines 94-127): Builds SQL GROUP BY clauses
- **Join Pushdown** (lines 134-257): Constructs cross-table SQL queries
- **TopN Pushdown** (lines 307-316): Generates ORDER BY ... LIMIT

### 4. V1 vs V2 Pushdown Comparison

#### 4.1 V1 DataSourceStrategy

**File**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/DataSourceStrategy.scala`

The V1 approach (lines 600-732):
- Uses `sources.Filter` types (EqualTo, LessThan, etc.)
- Translation via `translateFilter()` and `translateLeafNodeFilter()`
- Data sources implement `PrunedFilteredScan` or `BaseRelation.unhandledFilters()`

```scala
// Lines 675-678
protected[sql] def translateFilter(
    predicate: Expression, supportNestedPredicatePushdown: Boolean): Option[Filter]
```

#### 4.2 Key Differences

| Aspect | V1 | V2 |
|--------|----|----|
| Filter Types | `sources.Filter` | `Predicate` (richer) |
| Expression Model | Limited operators | Full expression tree |
| Aggregate Pushdown | Not supported | Full support |
| Join Pushdown | Not supported | Supported |
| Capability Declaration | Interface methods | Mixin traits |
| Column Pruning | `PrunedScan` | `SupportsPushDownRequiredColumns` |

### 5. Partition Pruning and Dynamic Filters

#### 5.1 PruneFileSourcePartitions

**File**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/PruneFileSourcePartitions.scala`

Static partition pruning for Hadoop file sources:

```scala
// Lines 50-97
override def apply(plan: LogicalPlan): LogicalPlan = plan transformDown {
  case op @ PhysicalOperation(projects, filters,
      logicalRelation @ LogicalRelationWithTable(
        fsRelation @ HadoopFsRelation(catalogFileIndex: CatalogFileIndex, ...)))
      if filters.nonEmpty && fsRelation.partitionSchema.nonEmpty =>
    // Extract partition key filters and prune
}
```

For V2 sources, partition pruning is handled within the scan builder via partition filter separation in `FileScanBuilder.pushFilters()`.

#### 5.2 PlanDynamicPruningFilters

**File**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/dynamicpruning/PlanDynamicPruningFilters.scala`

Rewrites dynamic pruning subqueries to reuse broadcast exchanges:

```scala
// Lines 49-91
override def apply(plan: SparkPlan): SparkPlan = {
  plan.transformAllExpressionsWithPruning(_.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
    case DynamicPruningSubquery(...) =>
      // If broadcast can be reused, create SubqueryBroadcastExec
      // Otherwise, create SubqueryExec with aggregate
  }
}
```

For V2 sources, dynamic pruning filters are passed to `BatchScanExec` as runtime filters (lines 64-67 in BatchScanExec.scala):
```scala
val dataSourceFilters = runtimeFilters.flatMap {
  case DynamicPruningExpression(e) => DataSourceV2Strategy.translateRuntimeFilterV2(e)
}
```

#### 5.3 InjectRuntimeFilter

**File**: `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/InjectRuntimeFilter.scala`

Injects bloom filters for shuffle join optimization:

```scala
// Lines 52-76
private def injectBloomFilter(...): LogicalPlan = {
  val bloomFilterAgg = new BloomFilterAggregate(new XxHash64(Seq(filterCreationSideKey)))
  val filter = BloomFilterMightContain(bloomFilterSubquery, new XxHash64(...))
  Filter(filter, filterApplicationSidePlan)
}
```

V2 sources can benefit from runtime filters if they implement `SupportsRuntimeV2Filtering`.

### 6. V2 Execution Classes Overview

The `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/` directory contains 128 files organized as:

#### 6.1 Scan Execution Nodes

| Class | Purpose | Lines |
|-------|---------|-------|
| `BatchScanExec` | Main V2 scan executor | 169 |
| `MicroBatchScanExec` | Streaming micro-batch scans | - |
| `ContinuousScanExec` | Continuous streaming scans | - |
| `DataSourceV2ScanExecBase` | Base class with common logic | - |

#### 6.2 Format-Specific Implementations

**Parquet**: ParquetScan, ParquetScanBuilder, ParquetTable, ParquetPartitionReaderFactory
**ORC**: OrcScan, OrcScanBuilder, OrcTable, OrcPartitionReaderFactory
**CSV**: CSVScan, CSVScanBuilder, CSVTable, CSVPartitionReaderFactory
**JSON**: JsonScan, JsonScanBuilder, JsonTable, JsonPartitionReaderFactory
**JDBC**: JDBCScan, JDBCScanBuilder, JDBCTable, JDBCV1RelationFromV2Scan
**Text**: TextScan, TextScanBuilder, TextTable, TextPartitionReaderFactory

#### 6.3 Write Execution

| Class | Purpose |
|-------|---------|
| `WriteToDataSourceV2Exec` | Main V2 write executor |
| `V1FallbackWriters` | V1 compatibility layer |
| `FileBatchWrite` | File-based batch writes |
| `FileWrite` | Base file write logic |

#### 6.4 DDL Command Executors

- `CreateTableExec`, `DropTableExec`, `ReplaceTableExec`
- `AlterTableExec`, `RenameTableExec`
- `CreateNamespaceExec`, `DropNamespaceExec`
- `AddPartitionExec`, `DropPartitionExec`, `RenamePartitionExec`
- `TruncateTableExec`, `TruncatePartitionExec`

---

## Architecture Diagrams

### Pushdown Flow

```mermaid
flowchart TD
    subgraph Optimizer["Catalyst Optimizer"]
        A[LogicalPlan with DataSourceV2Relation] --> B[V2ScanRelationPushDown Rule]
        B --> C[createScanBuilder]
        C --> D[pushDownFilters]
        D --> E[pushDownAggregates]
        E --> F[pushDownLimitAndOffset]
        F --> G[pruneColumns]
        G --> H[DataSourceV2ScanRelation]
    end

    subgraph ScanBuilder["ScanBuilder Process"]
        I[ScanBuilderHolder] --> J{Check Capabilities}
        J -->|SupportsPushDownFilters| K[pushFilters]
        J -->|SupportsPushDownAggregates| L[pushAggregation]
        J -->|SupportsPushDownLimit| M[pushLimit]
        J -->|SupportsPushDownRequiredColumns| N[pruneColumns]
        K --> O[Build Scan]
        L --> O
        M --> O
        N --> O
    end

    subgraph Execution["Physical Execution"]
        P[BatchScanExec] --> Q[DataSourceRDD]
        Q --> R[PartitionReaderFactory]
        R --> S[Data Source]
    end

    H --> P
    O --> P
```

### Expression Translation

```mermaid
flowchart LR
    subgraph Catalyst["Catalyst Expressions"]
        A1[EqualTo]
        A2[And/Or/Not]
        A3[AggregateExpression]
        A4[SortOrder]
    end

    subgraph Translation["Translation Layer"]
        B[V2ExpressionBuilder]
        C[DataSourceStrategy.translateFilter]
        D[translateAggregation]
    end

    subgraph V2Expr["V2 Expressions"]
        E1[Predicate]
        E2[V2And/V2Or/V2Not]
        E3[Aggregation]
        E4[V2SortOrder]
    end

    A1 --> B --> E1
    A2 --> B --> E2
    A3 --> D --> E3
    A4 --> C --> E4
```

### ScanBuilder Capability Interfaces

```mermaid
classDiagram
    class ScanBuilder {
        +build() Scan
    }

    class SupportsPushDownFilters {
        +pushFilters(filters) Filter[]
        +pushedFilters() Filter[]
    }

    class SupportsPushDownV2Filters {
        +pushPredicates(predicates) Predicate[]
        +pushedPredicates() Predicate[]
    }

    class SupportsPushDownAggregates {
        +pushAggregation(aggregation) boolean
        +supportCompletePushDown(aggregation) boolean
    }

    class SupportsPushDownLimit {
        +pushLimit(limit) boolean
        +isPartiallyPushed() boolean
    }

    class SupportsPushDownTopN {
        +pushTopN(orders, limit) boolean
    }

    class SupportsPushDownRequiredColumns {
        +pruneColumns(schema) void
    }

    class SupportsPushDownJoin {
        +isOtherSideCompatibleForJoin(other) boolean
        +pushDownJoin(...) boolean
    }

    ScanBuilder <|-- FileScanBuilder
    ScanBuilder <|-- JDBCScanBuilder

    FileScanBuilder ..|> SupportsPushDownRequiredColumns
    FileScanBuilder ..|> SupportsPushDownFilters

    JDBCScanBuilder ..|> SupportsPushDownV2Filters
    JDBCScanBuilder ..|> SupportsPushDownAggregates
    JDBCScanBuilder ..|> SupportsPushDownLimit
    JDBCScanBuilder ..|> SupportsPushDownTopN
    JDBCScanBuilder ..|> SupportsPushDownJoin
```

### Partition Pruning and Dynamic Filters

```mermaid
flowchart TD
    subgraph Static["Static Pruning"]
        A[Query with Filter] --> B[PruneFileSourcePartitions]
        B --> C[Extract Partition Predicates]
        C --> D[CatalogFileIndex.filterPartitions]
        D --> E[Pruned File List]
    end

    subgraph Dynamic["Dynamic Pruning"]
        F[Join with Broadcast Side] --> G[PartitionPruning Rule]
        G --> H[DynamicPruningSubquery]
        H --> I[PlanDynamicPruningFilters]
        I -->|Reuse Broadcast| J[SubqueryBroadcastExec]
        I -->|No Broadcast| K[SubqueryExec]
    end

    subgraph Runtime["Runtime Filters"]
        L[Shuffle Join] --> M[InjectRuntimeFilter]
        M --> N[Extract Selective Filter]
        N --> O[BloomFilterAggregate]
        O --> P[BloomFilterMightContain Filter]
    end

    subgraph V2Integration["V2 Integration"]
        Q[BatchScanExec] --> R[runtimeFilters]
        R --> S{SupportsRuntimeV2Filtering?}
        S -->|Yes| T[filter with V2 predicates]
        S -->|No| U[Apply post-scan]
    end

    J --> Q
    K --> Q
    P --> Q
```

---

## Code References

### Core Files

| File | Path | Key Lines |
|------|------|-----------|
| V2ScanRelationPushDown | `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/V2ScanRelationPushDown.scala` | 44-64, 71-106, 320-648 |
| PushDownUtils | `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/PushDownUtils.scala` | 42-116, 182-213 |
| V2ExpressionBuilder | `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/util/V2ExpressionBuilder.scala` | 36-75, 93-367, 369-427 |
| DataSourceV2Strategy | `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DataSourceV2Strategy.scala` | 57-618, 621-756 |
| DataSourceStrategy | `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/DataSourceStrategy.scala` | 450-506, 600-793 |
| FileScanBuilder | `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/FileScanBuilder.scala` | 30-106 |
| JDBCScanBuilder | `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/jdbc/JDBCScanBuilder.scala` | 36-349 |
| ParquetScanBuilder | `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/parquet/ParquetScanBuilder.scala` | 35-124 |
| BatchScanExec | `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/BatchScanExec.scala` | 38-168 |

### Pruning Files

| File | Path | Key Lines |
|------|------|-----------|
| PruneFileSourcePartitions | `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/PruneFileSourcePartitions.scala` | 35-98 |
| PlanDynamicPruningFilters | `/sql/core/src/main/scala/org/apache/spark/sql/execution/dynamicpruning/PlanDynamicPruningFilters.scala` | 37-93 |
| InjectRuntimeFilter | `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/InjectRuntimeFilter.scala` | 37-339 |

### Capability Interfaces

| Interface | Path |
|-----------|------|
| SupportsPushDownFilters | `/sql/catalyst/src/main/java/org/apache/spark/sql/connector/read/SupportsPushDownFilters.java` |
| SupportsPushDownV2Filters | `/sql/catalyst/src/main/java/org/apache/spark/sql/connector/read/SupportsPushDownV2Filters.java` |
| SupportsPushDownAggregates | `/sql/catalyst/src/main/java/org/apache/spark/sql/connector/read/SupportsPushDownAggregates.java` |
| SupportsPushDownLimit | `/sql/catalyst/src/main/java/org/apache/spark/sql/connector/read/SupportsPushDownLimit.java` |
| SupportsPushDownOffset | `/sql/catalyst/src/main/java/org/apache/spark/sql/connector/read/SupportsPushDownOffset.java` |
| SupportsPushDownTopN | `/sql/catalyst/src/main/java/org/apache/spark/sql/connector/read/SupportsPushDownTopN.java` |
| SupportsPushDownRequiredColumns | `/sql/catalyst/src/main/java/org/apache/spark/sql/connector/read/SupportsPushDownRequiredColumns.java` |
| SupportsPushDownTableSample | `/sql/catalyst/src/main/java/org/apache/spark/sql/connector/read/SupportsPushDownTableSample.java` |
| SupportsPushDownJoin | `/sql/catalyst/src/main/java/org/apache/spark/sql/connector/read/SupportsPushDownJoin.java` |
| SupportsPushDownVariantExtractions | `/sql/catalyst/src/main/java/org/apache/spark/sql/connector/read/SupportsPushDownVariantExtractions.java` |

---

## Summary

Honey child, this DataSource V2 pushdown architecture is truly a testament to good software design! It provides:

1. **Extensibility**: Data sources declare capabilities via mixin interfaces
2. **Flexibility**: Expression translation supports rich predicate and aggregate types
3. **Performance**: Pushdown reduces data movement and leverages native source optimizations
4. **Compatibility**: V1 fallback ensures backward compatibility
5. **Integration**: Seamless interaction with partition pruning and dynamic filtering

The system follows a clean separation of concerns - the optimizer handles rule application, scan builders negotiate capabilities, and execution nodes carry out the physical operations. Now THAT's what I call beautiful code, Sugar!
