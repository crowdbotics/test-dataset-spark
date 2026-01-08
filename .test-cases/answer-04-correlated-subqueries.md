# Complete Execution Path of Correlated Scalar Subqueries in Apache Spark

## Executive Summary

Correlated scalar subqueries in Apache Spark undergo one of the most complex transformation pipelines in the Catalyst optimizer, involving 15+ distinct rule applications across parsing, analysis, optimization, and physical planning phases. This document traces the complete execution path from SQL text through code generation and runtime execution.

**Key Components:**
1. **SQL Parsing**: SparkSQL parser converts text to unresolved logical plan with `ScalarSubquery` expression nodes
2. **Analysis Phase**: `ResolveSubquery` analyzer rule resolves outer references and validates subquery semantics
3. **Decorrelation**: `DecorrelateInnerQuery` transforms dependent nested-loop semantics into join-based execution using domain joins
4. **Subquery Rewriting**: Three interconnected rules (`RewriteCorrelatedScalarSubquery`, `RewritePredicateSubquery`, `RewriteLateralSubquery`) convert subqueries to explicit joins
5. **Physical Planning**: `JoinSelection` strategy selects optimal join implementations (BroadcastHash, SortMerge, ShuffledHash)
6. **AQE Runtime Re-optimization**: `DynamicJoinSelection` and `AQEOptimizer` adjust join strategies based on runtime statistics

**Transformation Count**: The complete pipeline involves at least **18 distinct optimizer rules** spanning 6 batches, plus physical planning strategies and AQE runtime rules.

**Design Philosophy**: Spark's approach is based on the seminal paper "Unnesting Arbitrary Queries" by Thomas Neumann and Alfons Kemper, implementing domain joins to handle both equality and non-equality correlation predicates while correctly addressing the COUNT bug in aggregations.

---

## Detailed Answer

### Phase 1: SQL Parsing to Logical Plan

When Spark receives a correlated scalar subquery like:
```sql
SELECT a, (SELECT MAX(b) FROM t2 WHERE t2.c = t1.a) FROM t1
```

The parser creates an unresolved logical plan containing a `ScalarSubquery` expression:

```
Project [a, scalar-subquery#1]
+- Relation t1 [a, b]
   +- SubqueryAlias
      +- Aggregate [MAX(b)]
         +- Filter [c = outer(a)]
            +- Relation t2 [b, c]
```

**Key File**: `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/subquery.scala` (lines 410-456)

### Phase 2: Analysis - ResolveSubquery

The `ResolveSubquery` analyzer rule (line 2348 in `Analyzer.scala`) performs:
1. Recursive analysis of the subquery plan with outer plan context
2. Resolution of `OuterReference` expressions against the outer query schema
3. Recording outer references as children of `SubqueryExpression`

```scala
object ResolveSubquery extends Rule[LogicalPlan] {
  private def resolveSubQuery(e: SubqueryExpression, outer: LogicalPlan)(...) = {
    val newSubqueryPlan = AnalysisContext.withOuterPlan(outer) {
      executeSameContext(e.plan)
    }
    // Record outer references as children
    f(newSubqueryPlan, SubExprUtils.getOuterReferences(newSubqueryPlan))
  }
}
```

**Key File**: `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala` (lines 2348-2424)

### Phase 3: Decorrelation - DecorrelateInnerQuery

The decorrelation framework transforms correlated subqueries from dependent nested-loop semantics to efficient join-based execution.

#### 3.1 Core Algorithm

The `DecorrelateInnerQuery` object (lines 86-1117) implements the Neumann-Kemper algorithm:

1. **Collect Outer References**: Traverse inner query collecting `OuterReference` expressions
2. **Build Domain**: Create distinct aggregation of outer reference values
3. **Insert DomainJoin**: Place placeholder joins where decorrelation reaches uncorrelated subtrees
4. **Rewrite Domain Joins**: Convert `DomainJoin` placeholders to actual joins with the outer query

```scala
object DecorrelateInnerQuery extends PredicateHelper {
  def apply(innerPlan: LogicalPlan, outerPlan: LogicalPlan, handleCountBug: Boolean = false)
    : (LogicalPlan, Seq[Expression]) = {
    // Recursive decorrelation with domain tracking
    def decorrelate(plan: LogicalPlan, parentOuterReferences: AttributeSet,
                    aggregated: Boolean, underSetOp: Boolean): ReturnType = {
      // ... complex recursive transformation
    }
  }
}
```

**Key File**: `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuery.scala`

#### 3.2 Domain Join Handling

For equality predicates like `outer(c) = a`:
```
Aggregate [] [min(b)]            Aggregate [a] [min(b), a]
+- Filter (outer(c) = a)   =>   +- Relation [t1]
   +- Relation [t1]

Join conditions: [c = a]
```

For non-equality predicates like `outer(c) > a`:
```
Aggregate [] [min(b)]            Aggregate [c'] [min(b), c']
+- Filter (outer(c) > a)   =>   +- Filter (c' > a)
   +- Relation [t1]                  +- DomainJoin [c']
                                        +- Relation [t1]

Join conditions: [c <=> c']
```

The `canPullUpOverAgg` function (line 106) determines which predicates can be safely pulled over aggregations:
- Only equality predicates with simple attribute references can be pulled up
- Cast expressions that guarantee 1:1 mapping are allowed
- Complex expressions or non-equality comparisons require domain joins

#### 3.3 COUNT Bug Handling

The COUNT bug occurs when a subquery with `COUNT(*)` returns 0 instead of NULL for non-matching outer rows. The framework addresses this by:

1. Detecting aggregates with empty grouping expressions that use functions with non-null defaults
2. Adding an `alwaysTrue` marker column
3. Using left outer domain joins with conditional result rewriting

```scala
if (groupingExpressions.isEmpty && handleCountBug) {
  val resultMap = RewriteCorrelatedScalarSubquery.evalAggregateOnZeroTups(newAggregate)
  val alwaysTrue = Alias(Literal.TrueLiteral, "alwaysTrue")()
  // Insert left outer domain join and conditional expression
  val domainJoin = DomainJoin(domainAttrs, agg, LeftOuter, condition)
}
```

**Key Lines**: DecorrelateInnerQuery.scala lines 794-918

### Phase 4: Subquery Rewrite Rules

Three interconnected rules in the `RewriteSubquery` batch transform subqueries into explicit joins:

#### 4.1 RewriteCorrelatedScalarSubquery (lines 693-1080)

Transforms scalar subqueries into LEFT OUTER joins:

```scala
object RewriteCorrelatedScalarSubquery extends Rule[LogicalPlan] with AliasHelper {
  private def constructLeftJoins(child: LogicalPlan, subqueries: ArrayBuffer[ScalarSubquery])
    : (LogicalPlan, AttributeMap[Attribute]) = {
    subqueries.foldLeft(child) {
      case (currentChild, ScalarSubquery(sub, _, _, conditions, subHint, mayHaveCountBug, needSingleJoin)) =>
        val query = DecorrelateInnerQuery.rewriteDomainJoins(currentChild, sub, conditions)
        // Handle COUNT bug cases with alwaysTrue marker
        // Join with LeftOuter or LeftSingle depending on cardinality guarantee
    }
  }
}
```

**Key File**: `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/subquery.scala` (lines 693-1080)

#### 4.2 RewritePredicateSubquery (lines 56-451)

Transforms EXISTS and IN subqueries into semi/anti joins:

```scala
object RewritePredicateSubquery extends Rule[LogicalPlan] with PredicateHelper {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(...) {
    case Filter(condition, child) if SubqueryExpression.hasInOrCorrelatedExistsSubquery(condition) =>
      // EXISTS -> LeftSemi join
      // NOT EXISTS -> LeftAnti join
      // IN -> LeftSemi with equality conditions
      // NOT IN -> LeftAnti with NULL-aware conditions
  }
}
```

**Key File**: `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/subquery.scala` (lines 56-451)

#### 4.3 RewriteLateralSubquery (lines 1085-1094)

Converts lateral subqueries to explicit joins:

```scala
object RewriteLateralSubquery extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithPruning(...) {
    case LateralJoin(left, LateralSubquery(sub, _, _, joinCond, subHint), joinType, condition) =>
      val newRight = DecorrelateInnerQuery.rewriteDomainJoins(left, sub, joinCond)
      Join(left, newRight, joinType, newCond, JoinHint(None, subHint))
  }
}
```

### Phase 5: Physical Planning - JoinSelection Strategy

The `JoinSelection` strategy (lines 181-425 in `SparkStrategies.scala`) converts logical joins to physical operators:

#### 5.1 Equi-Join Selection Priority (with hints)

1. **Broadcast Hash Join**: When join keys exist and one side is small enough to broadcast
2. **Sort Merge Join**: When keys are sortable
3. **Shuffle Hash Join**: When one side is small enough for local hash maps
4. **Cartesian Product**: For inner-like joins without better options
5. **Broadcast Nested Loop Join**: Fallback for all cases

```scala
object JoinSelection extends Strategy with JoinSelectionHelper {
  def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case j @ ExtractEquiJoinKeys(joinType, leftKeys, rightKeys, nonEquiCond, _, left, right, hint) =>
      // Try strategies in priority order based on hints and statistics
      createBroadcastHashJoin(onlyLookingAtHint = true)
        .orElse(createSortMergeJoin())
        .orElse(createShuffleHashJoin(onlyLookingAtHint = true))
        .getOrElse(createJoinWithoutHint())
  }
}
```

**Key File**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala` (lines 181-425)

#### 5.2 Non-Equi Join Selection

For joins without equi-join keys (common with non-equality correlation predicates):
1. Broadcast Nested Loop Join (preferred)
2. Cartesian Product (for inner-like joins)

### Phase 6: AQE Runtime Re-optimization

Adaptive Query Execution re-optimizes join strategies based on runtime statistics.

#### 6.1 AdaptiveSparkPlanExec

The `AdaptiveSparkPlanExec` (lines 69-300+) orchestrates runtime re-optimization:

```scala
case class AdaptiveSparkPlanExec(inputPlan: SparkPlan, context: AdaptiveExecutionContext, ...) {
  // Logical plan optimizer for re-optimization
  private val optimizer = new AQEOptimizer(conf, context.session.sessionState.adaptiveRulesHolder.runtimeOptimizerRules)

  // Physical optimizer rules per stage
  private val queryStageOptimizerRules: Seq[Rule[SparkPlan]] = Seq(
    PlanAdaptiveDynamicPruningFilters(this),
    ReuseAdaptiveSubquery(context.subqueryCache),
    OptimizeSkewInRebalancePartitions,
    CoalesceShufflePartitions(context.session),
    OptimizeShuffleWithLocalRead
  )
}
```

**Key File**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala`

#### 6.2 DynamicJoinSelection

Runtime join strategy adjustment based on actual partition statistics:

```scala
object DynamicJoinSelection extends Rule[LogicalPlan] with JoinSelectionHelper {
  // Detects high empty partition ratios -> demote broadcast
  // Detects small partition sizes -> prefer shuffle hash
  private def selectJoinStrategy(join: Join, isLeft: Boolean): Option[JoinStrategyHint] = {
    // Analyze MapOutputStatistics for partition sizes
    val manyEmptyInPlan = hasManyEmptyPartitions(stage.mapStats.get)
    val preferShuffleHash = preferShuffledHashJoin(stage.mapStats.get)
    // Return appropriate hint: SHUFFLE_HASH, NO_BROADCAST_HASH, or PREFER_SHUFFLE_HASH
  }
}
```

**Key File**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala`

#### 6.3 AQEOptimizer

Lightweight optimizer for runtime plan adjustments:

```scala
class AQEOptimizer(conf: SQLConf, extendedRuntimeOptimizerRules: Seq[Rule[LogicalPlan]]) {
  private val defaultBatches = Seq(
    Batch("Propagate Empty Relations", fixedPoint, AQEPropagateEmptyRelation, ...),
    Batch("Dynamic Join Selection", Once, DynamicJoinSelection),
    Batch("Eliminate Limits", fixedPoint, EliminateLimits),
    Batch("Optimize One Row Plan", fixedPoint, OptimizeOneRowPlan)
  )
}
```

**Key File**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AQEOptimizer.scala`

### Edge Cases for Correlation Predicates

#### Equality Predicates
- Can be pulled up over aggregations without domain joins
- Direct join condition between outer and inner attributes
- Example: `outer(a) = b` becomes join condition `a = b`

#### Non-Equality Predicates
- Require domain joins to preserve semantics
- Domain attributes added to grouping expressions
- Example: `outer(a) > b` requires domain join on outer attribute `a`

#### Multi-Level Correlation
- Currently limited support (blocked in CheckAnalysis for deep correlation)
- Outer references in aggregate functions handled specially via `getOuterReferences`
- Mixed outer/local references under aggregates disallowed

#### Set Operations (UNION, INTERSECT, EXCEPT)
- Domain conditions pushed through set operations
- Different attribute mappings for left/right children
- INTERSECT/EXCEPT DISTINCT rewritten to semi/anti joins before domain join rewriting

---

## Complete Rule Transformation Sequence

### 15+ Rule Transformations Involved:

#### Analysis Phase
1. **ResolveSubquery** - Resolves outer references and subquery plans

#### Optimization Phase - Pullup Correlated Expressions Batch
2. **OptimizeOneRowRelationSubquery** - Inlines simple subqueries with OneRowRelation
3. **PullOutNestedDataOuterRefExpressions** - Handles nested data type outer references
4. **PullupCorrelatedPredicates** - Pulls correlated predicates from subqueries, invokes DecorrelateInnerQuery

#### Optimization Phase - Subquery Batch
5. **OptimizeSubqueries** - Recursively optimizes subquery plans

#### Replace Operators Batch
6. **ReplaceIntersectWithSemiJoin** - Converts INTERSECT to semi-join
7. **ReplaceExceptWithAntiJoin** - Converts EXCEPT to anti-join

#### Operator Optimization Batch
8. **RewriteCorrelatedScalarSubquery** - Converts scalar subqueries to LEFT OUTER joins
9. **RewriteLateralSubquery** - Converts lateral joins to explicit joins
10. **PushDownPredicates** - Pushes predicates through operators
11. **ColumnPruning** - Removes unnecessary columns
12. **CollapseProject** - Combines adjacent projections

#### RewriteSubquery Batch
13. **RewritePredicateSubquery** - Converts EXISTS/IN to semi/anti joins
14. **PushPredicateThroughJoin** - Optimizes join predicates
15. **LimitPushDown** - Pushes limits through operators

#### Physical Planning
16. **JoinSelection** - Selects physical join implementation

#### AQE Runtime
17. **DynamicJoinSelection** - Runtime join strategy adjustment
18. **OptimizeSkewedJoin** - Handles skewed partition optimization

---

## Mermaid Diagrams

### Complete Execution Flow

```mermaid
flowchart TB
    subgraph Parsing["Phase 1: SQL Parsing"]
        A[SQL Text] --> B[SparkSQL Parser]
        B --> C[Unresolved Logical Plan]
        C --> D[ScalarSubquery Expression]
    end

    subgraph Analysis["Phase 2: Analysis"]
        D --> E[ResolveSubquery]
        E --> F[Resolve OuterReferences]
        F --> G[Record Outer Attributes]
        G --> H[Resolved Logical Plan]
    end

    subgraph Decorrelation["Phase 3: Decorrelation"]
        H --> I[PullupCorrelatedPredicates]
        I --> J[DecorrelateInnerQuery]
        J --> K{Predicate Type?}
        K -->|Equality| L[Pull Up Over Aggregate]
        K -->|Non-Equality| M[Insert DomainJoin]
        L --> N[Build Join Conditions]
        M --> N
    end

    subgraph Rewrite["Phase 4: Subquery Rewrite"]
        N --> O[RewriteCorrelatedScalarSubquery]
        O --> P[rewriteDomainJoins]
        P --> Q[LEFT OUTER Join]
        Q --> R{COUNT Bug?}
        R -->|Yes| S[Add alwaysTrue Marker]
        R -->|No| T[Direct Join]
        S --> U[Conditional Result]
        T --> U
    end

    subgraph Physical["Phase 5: Physical Planning"]
        U --> V[JoinSelection Strategy]
        V --> W{Join Type Selection}
        W -->|Small Table| X[BroadcastHashJoin]
        W -->|Sortable Keys| Y[SortMergeJoin]
        W -->|No Equi-Keys| Z[BroadcastNestedLoopJoin]
    end

    subgraph AQE["Phase 6: AQE Runtime"]
        X --> AA[AdaptiveSparkPlanExec]
        Y --> AA
        Z --> AA
        AA --> AB[Materialize Stages]
        AB --> AC[DynamicJoinSelection]
        AC --> AD[Re-optimize Joins]
        AD --> AE[Execute Final Plan]
    end
```

### DecorrelateInnerQuery Algorithm

```mermaid
flowchart TB
    subgraph Input["Input"]
        A[Correlated Subquery Plan]
        B[Outer Plan]
    end

    subgraph Decorrelate["Decorrelate Process"]
        A --> C{Has Outer References?}
        C -->|No| D[Return Plan as-is]
        C -->|Yes| E[Process Node Type]

        E --> F{Node Type}
        F -->|Filter| G[Split Correlated/Uncorrelated]
        F -->|Aggregate| H[Add to Grouping Expressions]
        F -->|Project| I[Replace Outer References]
        F -->|Join| J[Push to Both Sides]

        G --> K{Aggregated Context?}
        K -->|Yes| L[canPullUpOverAgg?]
        K -->|No| M[Use as Join Condition]

        L -->|Yes| M
        L -->|No| N[Insert DomainJoin]

        H --> O{Empty Grouping + COUNT Bug?}
        O -->|Yes| P[Insert LeftOuter DomainJoin]
        O -->|No| Q[Add Domain Attrs to Groups]

        N --> R[Build Domain Join Conditions]
        P --> R
        Q --> R
    end

    subgraph Output["Output"]
        D --> S[Decorrelated Plan]
        M --> S
        R --> S
        S --> T[Join Conditions]
    end
```

### Subquery Type Handling

```mermaid
flowchart LR
    subgraph SubqueryTypes["Subquery Expression Types"]
        A[ScalarSubquery]
        B[Exists]
        C[ListQuery/IN]
        D[LateralSubquery]
    end

    subgraph Rewriters["Rewrite Rules"]
        E[RewriteCorrelatedScalarSubquery]
        F[RewritePredicateSubquery]
        G[RewriteLateralSubquery]
    end

    subgraph JoinTypes["Result Join Types"]
        H[LeftOuter/LeftSingle]
        I[LeftSemi]
        J[LeftAnti]
        K[Inner/LeftOuter/Cross]
    end

    A --> E --> H
    B -->|EXISTS| F --> I
    B -->|NOT EXISTS| F --> J
    C -->|IN| F --> I
    C -->|NOT IN| F --> J
    D --> G --> K
```

---

## Code References

| Component | File Path | Lines |
|-----------|-----------|-------|
| DecorrelateInnerQuery | `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuery.scala` | 1-1117 |
| canPullUpOverAgg | Same file | 106-122 |
| rewriteDomainJoins | Same file | 389-462 |
| COUNT Bug handling | Same file | 794-918 |
| RewriteCorrelatedScalarSubquery | `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/subquery.scala` | 693-1080 |
| constructLeftJoins | Same file | 896-1003 |
| RewritePredicateSubquery | Same file | 56-451 |
| RewriteLateralSubquery | Same file | 1085-1094 |
| PullupCorrelatedPredicates | Same file | 462-688 |
| ScalarSubquery expression | `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/subquery.scala` | 410-456 |
| SubExprUtils | Same file | 144-391 |
| DomainJoin logical node | `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/basicLogicalOperators.scala` | 2073-2090 |
| JoinSelection strategy | `/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala` | 181-425 |
| Optimizer batches | `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala` | 100-279 |
| AdaptiveSparkPlanExec | `/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala` | 69-300+ |
| DynamicJoinSelection | `/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala` | 1-129 |
| AQEOptimizer | `/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AQEOptimizer.scala` | 1-85 |
| ResolveSubquery | `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala` | 2348-2424 |
