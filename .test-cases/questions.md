# Apache Spark Codebase - Deep Analysis Questions

These 10 questions were selected to rigorously test an AI system's ability to reason over the entire Apache Spark codebase (~1.6M LOC, Scala 68% + Python 19% + Java 7%).

## Selection Criteria
- Spans multiple modules (core, sql, mllib, streaming, resource-managers, python, R)
- Requires understanding multiple programming languages (Scala, Python, Java)
- Cannot be answered without deep code analysis (500k+ tokens)
- Requires both architectural understanding AND implementation details
- Would take a human 2+ weeks to research and document

---

## Question 1: Fault-Tolerant Shuffle with Push-Based Merging

**Trace the complete end-to-end data flow of a shuffle operation from when a ShuffleDependency is created through to when a reducer task successfully reads merged shuffle blocks, including all failure recovery paths.**

Specifically address:
- How a map task writes shuffle data to local disk and pushes blocks to external shuffle services
- How shuffle merge is finalized on the external shuffle service
- How a reducer fetches data using push-based shuffle with fallback to original blocks when merged blocks are corrupted
- How FetchFailure triggers stage recomputation
- The interaction between MapOutputTracker, ShuffleStatus, MergeStatus, BlockManager, ShuffleBlockFetcherIterator, and PushBasedFetchHelper
- Epoch tracking via executorFailureEpoch and shuffleFileLostEpoch
- Checksum verification in ShuffleChecksumHelper

**Modules involved:** `core/scheduler/`, `core/shuffle/`, `core/storage/`, `common/network-shuffle/`

---

## Question 2: Memory Pressure Propagation and Task-Level Memory Arbitration

**Document the complete mechanism by which memory pressure propagates through Spark's unified memory management system when multiple concurrent tasks compete for execution memory during a shuffle spill scenario.**

Specifically address:
- How UnifiedMemoryManager's acquireExecutionMemory implements fair memory allocation using the 1/2N guarantee
- How TaskMemoryManager coordinates with ShuffleExternalSorter and ExternalAppendOnlyMap to trigger spills
- The exact sequence of events when storage memory is evicted to make room for execution
- How this interacts with unmanaged memory tracking for components like RocksDB
- How memory release propagates back through the system when a task completes or spills
- All synchronization mechanisms and potential deadlock scenarios

**Modules involved:** `core/memory/` (UnifiedMemoryManager, TaskMemoryManager, ExecutionMemoryPool, StorageMemoryPool), `core/shuffle/sort/`, `core/util/collection/`, `core/storage/memory/`

---

## Question 3: Stage Lifecycle and DAG Reconstruction During Indeterminate Stage Retries

**Document the complete lifecycle of a Stage object from creation through cleanup, with special focus on handling indeterminate stages where map outputs can change between attempts.**

Specifically address:
- How getOrCreateShuffleMapStage and getOrCreateParentStages build the stage DAG
- The relationship between shuffleIdToMapStage, stageIdToStage, and jobIdToStageIds
- How stage attempts are tracked and when old Stage objects are recreated for retried stages
- The special handling of indeterminate stages with shuffleMergeId and newShuffleMergeState()
- How RDD cache visibility tracking (cacheLocs and RDD_CACHE_VISIBILITY_TRACKING_ENABLED) affects stage recomputation
- The cleanup process preventing memory leaks in long-running applications including ContextCleaner's role

**Modules involved:** `core/scheduler/` (DAGScheduler, Stage, ShuffleMapStage, ResultStage, ActiveJob), `core/MapOutputTracker.scala`, `core/Dependency.scala`, `core/ContextCleaner.scala`

---

## Question 4: Correlated Subquery Execution Path

**Document the complete execution path of a complex correlated scalar subquery from SQL text parsing through Catalyst analysis, subquery decorrelation, optimization batches, physical planning, code generation, and runtime execution.**

Specifically address:
- How DecorrelateInnerQuery optimizer handles domain joins
- How RewriteCorrelatedScalarSubquery, RewriteLateralSubquery, and RewritePredicateSubquery interact
- How resulting join plans get physically planned through JoinSelection strategy
- How AQE (Adaptive Query Execution) re-optimizes these transformed joins at runtime
- Edge cases for different correlation predicates (equality vs. non-equality, multi-level correlation)
- The at least 15 different rule transformations involved

**Modules involved:** `sql/catalyst/optimizer/` (subquery.scala, DecorrelateInnerQuery.scala), `sql/catalyst/analysis/Analyzer.scala`, `sql/core/execution/SparkStrategies.scala`, `sql/core/execution/adaptive/`, `sql/core/execution/joins/`

---

## Question 5: Whole-Stage Code Generation Pipeline

**Provide a comprehensive analysis of Spark's whole-stage code generation system, documenting how operator code is generated, optimized, and compiled at runtime.**

Specifically address:
- The CodegenSupport trait's produce() and consume() protocol between operators
- How CodeGenerator.scala manages subexpression elimination, variable scoping, and the transition between interpreted and generated code
- The relationship between GenerateUnsafeProjection, GenerateMutableProjection, GeneratePredicate, and GenerateOrdering
- How WholeStageCodegenExec decides when to break codegen stages
- The fallback mechanisms when generated code exceeds JVM limits
- Janino compiler integration and generated Java code caching
- Interaction between codegen and the 104+ expression types

**Modules involved:** `sql/catalyst/expressions/codegen/`, `sql/catalyst/expressions/` (104+ files), `sql/core/execution/WholeStageCodegenExec.scala`, aggregate and join codegen support files

---

## Question 6: DataSource V2 Push-Down Architecture

**Document the complete architecture of DataSource V2's pushdown capabilities and their integration with Catalyst optimizer.**

Specifically address:
- How V2ScanRelationPushDown pushes filters, projections, aggregates, and limits to data sources
- The translation between Catalyst expressions and DataSource V2 Expression types in PushDownUtils.scala
- How FileScanBuilder, JDBCScanBuilder, and other scan builders implement capability negotiation
- The interaction between V2 pushdown and existing V1 DataSourceStrategy for predicate pushdown
- How partition pruning (PruneFileSourcePartitions), dynamic pruning (PlanDynamicPruningFilters), and runtime filters (InjectRuntimeFilter) interact with V2 sources
- All 70+ V2 execution classes and their relationships

**Modules involved:** `sql/core/execution/datasources/v2/` (70+ files), `sql/catalyst/connector/`, `sql/core/execution/datasources/`, `sql/catalyst/optimizer/`

---

## Question 7: Join Strategy Selection Across Batch and Streaming

**Provide a complete analysis of Spark's join handling from logical planning through physical execution, including both batch and streaming modes.**

Specifically address:
- The complete JoinSelection strategy in SparkStrategies.scala including hint processing, build-side selection, and fallback logic
- How each join type (BroadcastHashJoin, ShuffledHashJoin, SortMergeJoin, BroadcastNestedLoopJoin, CartesianProduct) is selected
- Exchange insertion logic in EnsureRequirements for shuffle and broadcast exchanges
- How AQE dynamically switches join strategies via DynamicJoinSelection and OptimizeSkewedJoin
- The streaming join implementation in StreamingSymmetricHashJoinExec and how it differs from batch
- Integration with HashedRelation building and JoinCodegenSupport
- Cost-based join reordering (CostBasedJoinReorder, JoinReorderDP)

**Modules involved:** `sql/core/execution/SparkStrategies.scala`, `sql/core/execution/joins/` (12+ files), `sql/core/execution/exchange/`, `sql/catalyst/optimizer/`, `sql/core/execution/adaptive/`, `sql/core/execution/streaming/`

---

## Question 8: Cross-Language Serialization (PySpark/SparkR/JVM/Connect)

**How does the complete data serialization and deserialization lifecycle work across PySpark, SparkR, and the JVM, including the Arrow-based optimizations, Py4J gateway, R backend communication, and how does this differ when using Spark Connect versus the classic API?**

Specifically address:
- Python via Py4J in /python/pyspark/java_gateway.py and PythonRunner.scala
- R via RBackend.scala and /R/pkg/R/
- Arrow serialization paths in ArrowPythonRunner.scala and /python/pyspark/sql/pandas/
- Cloudpickle serialization in PySpark worker.py
- The new Spark Connect gRPC-based architecture in /sql/connect/
- JVM serializers, cross-language protocol differences, and optimization strategies
- ExpressionEncoder and schema handling

**Modules involved:** `core/api/python/`, `core/api/r/`, `python/pyspark/`, `R/pkg/R/`, `sql/connect/`, `sql/catalyst/encoders/`, `sql/core/execution/python/`

---

## Question 9: Structured Streaming with Stateful Transformations

**Trace the complete execution path of a Structured Streaming query with stateful transformations (e.g., transformWithState) from PySpark through the JVM, including state store management, checkpoint coordination, watermark propagation, and integration with different cluster managers.**

Specifically address:
- Python streaming API in /python/pyspark/sql/streaming/
- SQL execution in /sql/core/execution/streaming/ (145+ files)
- Stateful operator implementations (transformwithstate)
- State store coordination (StateStoreCoordinator.scala)
- Checkpoint management and recovery
- Watermark propagation and late data handling
- Integration with YARN and Kubernetes executor lifecycle management
- Dynamic allocation during long-running streaming jobs

**Modules involved:** `python/pyspark/sql/streaming/`, `sql/core/execution/streaming/` (145 files), `sql/core/execution/streaming/state/`, `sql/core/execution/python/streaming/`, `resource-managers/kubernetes/`, `resource-managers/yarn/`

---

## Question 10: Resource Management Across Cluster Managers

**Analyze the complete resource management and scheduling architecture across YARN, Kubernetes, and Standalone cluster managers, specifically how ResourceProfile-based stage-level scheduling, dynamic executor allocation, external shuffle services, and executor decommissioning are implemented.**

Specifically address:
- ExternalClusterManager interface and implementations (KubernetesClusterManager, YarnClusterManager)
- ResourceProfile handling in /core/resource/
- Dynamic allocation across all managers
- Shuffle service implementations (YARN external shuffle vs K8s local disk shuffle)
- Executor decommissioning strategies
- How Python/R workloads' resource requirements propagate through the system
- Stage-level scheduling with different ResourceProfiles

**Modules involved:** `core/scheduler/`, `core/resource/`, `core/ExecutorAllocationManager.scala`, `resource-managers/kubernetes/core/scheduler/cluster/k8s/`, `resource-managers/yarn/deploy/yarn/`, `resource-managers/yarn/network/yarn/`

---

## Summary

| # | Question Topic | Primary Languages | Scope |
|---|----------------|-------------------|-------|
| 1 | Fault-Tolerant Shuffle | Scala, Java | Core (4+ packages) |
| 2 | Memory Pressure/Arbitration | Scala, Java | Core (5+ packages) |
| 3 | Stage Lifecycle/DAG | Scala | Core (6+ packages) |
| 4 | Correlated Subqueries | Scala | SQL (5+ packages) |
| 5 | Whole-Stage Codegen | Scala | SQL (4+ packages) |
| 6 | DataSource V2 Push-Down | Scala | SQL (4+ packages) |
| 7 | Join Strategy Selection | Scala | SQL + Streaming (6+ packages) |
| 8 | Cross-Language Serialization | Scala, Python, Java, R | Multi-module (7+ packages) |
| 9 | Structured Streaming Stateful | Scala, Python | SQL + Resource Managers (6+ packages) |
| 10 | Resource Management | Scala | Core + All Resource Managers (6+ packages) |
