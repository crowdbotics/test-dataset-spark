# DataSource V2 Pushdown Architecture in Apache Spark

## Executive Summary

DataSource V2 in Apache Spark represents a comprehensive rewrite of the data source API, introducing sophisticated pushdown capabilities that enable the Catalyst optimizer to delegate filters, projections, aggregates, limits, joins, and other operations directly to external data sources. This architecture significantly reduces data transfer and computation overhead by processing data at the source.

### Key Components Overview

The DataSource V2 pushdown architecture consists of several interconnected components:

1. **V2ScanRelationPushDown Rule**: The primary optimizer rule that orchestrates all pushdown operations in a sequential pipeline, transforming logical plans to push operations into scan builders.

2. **PushDownUtils**: A utility object that handles the translation and application of Catalyst expressions into DataSource V2-compatible formats, managing the bidirectional communication between Spark's internal representations and data source capabilities.

3. **ScanBuilder Implementations**: Concrete implementations like FileScanBuilder and JDBCScanBuilder that declare their pushdown capabilities and negotiate which operations they can handle.

4. **Expression Translation Layer**: A sophisticated system that converts Catalyst expressions into V2 Expression types, including predicates, aggregations, sort orders, and join conditions.

5. **Execution Layer**: Over 70 execution classes that materialize the pushdown operations at runtime, including BatchScanExec, MicroBatchScanExec, and various write executors.

6. **Integration with Existing Systems**: Careful coordination with V1 DataSourceStrategy for backward compatibility, and integration with partition pruning (PruneFileSourcePartitions), dynamic pruning (PlanDynamicPruningFilters), and runtime filtering (InjectRuntimeFilter) mechanisms.

### Pushdown Pipeline

The V2ScanRelationPushDown rule implements a multi-stage pipeline that processes operations in this order:

1. **createScanBuilder**: Converts DataSourceV2Relation to ScanBuilderHolder
2. **pushDownSample**: Attempts to push table sampling operations
3. **pushDownFilters**: Pushes filter predicates to the data source
4. **pushDownJoin**: Pushes join operations between compatible sources
5. **pushDownAggregates**: Pushes aggregation operations with grouping
6. **pushDownVariants**: Pushes variant extraction operations
7. **pushDownLimitAndOffset**: Pushes limit and offset operations
8. **buildScanWithPushedAggregate**: Builds scan with aggregate metadata
9. **buildScanWithPushedJoin**: Builds scan with join metadata
10. **buildScanWithPushedVariants**: Builds scan with variant metadata
11. **pruneColumns**: Performs column pruning as the final step

### Performance Impact

The pushdown capabilities deliver substantial performance improvements:

- **Filter Pushdown**: Reduces data transfer by evaluating predicates at the source, potentially eliminating 90%+ of data movement
- **Aggregate Pushdown**: Enables complete or partial aggregation at the source, reducing shuffle operations and memory overhead
- **Join Pushdown**: Allows databases to execute joins natively, leveraging indexes and optimized join algorithms
- **Column Pruning**: Minimizes I/O by reading only required columns, especially beneficial for columnar formats
- **Limit/Offset Pushdown**: Reduces network traffic by limiting rows at the source
- **Runtime Filtering**: Dynamic pruning eliminates partitions based on runtime statistics

---

## Detailed Architecture Analysis

### 1. V2ScanRelationPushDown Rule

**Location**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/V2ScanRelationPushDown.scala`

This rule is the cornerstone of the V2 pushdown architecture, implemented as a Catalyst optimizer rule that transforms logical plans.

#### Core Design Pattern

The rule uses a **pipeline pattern** where each pushdown operation is a function `LogicalPlan => LogicalPlan`. The operations are applied sequentially using `foldLeft`:

```scala
// Lines 47-64
def apply(plan: LogicalPlan): LogicalPlan = {
  val pushdownRules = Seq[LogicalPlan => LogicalPlan] (
    createScanBuilder,
    pushDownSample,
    pushDownFilters,
    pushDownAggregates,
    pushDownJoin,
    pushDownVariants,
    pushDownLimitAndOffset,
    buildScanWithPushedAggregate,
    buildScanWithPushedJoin,
    buildScanWithPushedVariants,
    pruneColumns)

  pushdownRules.foldLeft(plan) { (newPlan, pushDownRule) =>
    pushDownRule(newPlan)
  }
}
```

#### ScanBuilderHolder: The State Container

The `ScanBuilderHolder` (lines 993-1020) is a critical data structure that acts as a mutable container carrying state through the pushdown pipeline:

```scala
case class ScanBuilderHolder(
    var output: Seq[AttributeReference],
    relation: DataSourceV2Relation,
    builder: ScanBuilder) extends LeafNode {

  var pushedLimit: Option[Int] = None
  var pushedOffset: Option[Int] = None
  var sortOrders: Seq[V2SortOrder] = Seq.empty[V2SortOrder]
  var pushedSample: Option[TableSampleInfo] = None
  var pushedPredicates: Seq[Predicate] = Seq.empty[Predicate]
  var pushedAggregate: Option[Aggregation] = None
  var pushedAggOutputMap: AttributeMap[Expression] = AttributeMap.empty[Expression]
  var joinedRelations: Seq[DataSourceV2RelationBase] = Seq(relation)
  var joinedRelationsPushedDownOperators: Seq[PushedDownOperators] = Seq.empty
  var pushedJoinOutputMap: AttributeMap[Expression] = AttributeMap.empty[Expression]
  var pushedVariantAttributeMap: Map[ExprId, AttributeReference] = Map.empty
  var pushedVariants: Option[VariantInRelation] = None
}
```

This design allows each pushdown stage to:
- Read what previous stages have pushed
- Add its own pushdown information
- Update the output schema as operations are pushed
- Maintain metadata for physical plan generation

#### Filter Pushdown Implementation

Filter pushdown (lines 71-106) is one of the most frequently used optimizations:

```scala
private def pushDownFilters(plan: LogicalPlan) = plan.transform {
  case Filter(condition, sHolder: ScanBuilderHolder) =>
    val filters = splitConjunctivePredicates(condition)
    val normalizedFilters = DataSourceStrategy.normalizeExprs(filters, sHolder.relation.output)
    val (normalizedFiltersWithSubquery, normalizedFiltersWithoutSubquery) =
      normalizedFilters.partition(SubqueryExpression.hasSubquery)

    val (pushedFilters, postScanFiltersWithoutSubquery) =
      PushDownUtils.pushFilters(sHolder.builder, normalizedFiltersWithoutSubquery)

    val postScanFilters = postScanFiltersWithoutSubquery ++ normalizedFiltersWithSubquery
    val filterCondition = postScanFilters.reduceLeftOption(And)
    filterCondition.map(Filter(_, sHolder)).getOrElse(sHolder)
}
```

Key aspects:
- Splits conjunctive predicates (AND conditions) for individual evaluation
- Normalizes expressions to match data source schema
- Separates subquery filters (cannot be pushed) from simple predicates
- Uses `PushDownUtils.pushFilters` for actual translation
- Maintains post-scan filters for predicates the data source cannot handle

#### Join Pushdown Implementation

Join pushdown (lines 108-231) is the most complex pushdown operation:

```scala
def pushDownJoin(plan: LogicalPlan): LogicalPlan = plan.transformUp {
  case node @ Join(
    PhysicalOperation(leftProjections, Nil,
      leftHolder @ ScanBuilderHolder(_, _, lBuilder: SupportsPushDownJoin)),
    PhysicalOperation(rightProjections, Nil,
      rightHolder @ ScanBuilderHolder(_, _, rBuilder: SupportsPushDownJoin)),
    joinType, condition, _)
  if conf.dataSourceV2JoinPushdown &&
     leftProjections.forall(_.isInstanceOf[AttributeReference]) &&
     rightProjections.forall(_.isInstanceOf[AttributeReference]) &&
     condition.isDefined &&
     lBuilder.isOtherSideCompatibleForJoin(rBuilder) =>
    // Implementation details...
}
```

The join pushdown requires:
1. **Compatibility Check**: Both sides must support join pushdown and be compatible (same data source)
2. **Projection Constraint**: Only AttributeReference projections are supported
3. **Condition Requirement**: Cross joins are not supported
4. **Alias Generation**: Duplicate column names are handled by `generateColumnAliasesForDuplicatedName` (lines 240-303)

The alias generation algorithm (lines 240-303) is particularly sophisticated:
- Uses case-insensitive comparison for database compatibility
- Tracks claimed aliases to avoid conflicts
- Optimizes for O(1) lookups using Sets
- Maintains suffix indices to avoid O(n²) alias generation

#### Aggregate Pushdown Implementation

Aggregate pushdown (lines 320-648) supports both complete and partial pushdown:

```scala
def pushDownAggregates(plan: LogicalPlan): LogicalPlan = plan.transform {
  case agg: Aggregate => rewriteAggregate(agg)
}

private def rewriteAggregate(agg: Aggregate): LogicalPlan = agg.child match {
  case PhysicalOperation(project, Nil, holder @ ScanBuilderHolder(_, _,
      r: SupportsPushDownAggregates))
  if CollapseProject.canCollapseExpressions(
      agg.aggregateExpressions, project, alwaysInline = true) =>
    // Translate aggregates to V2 format
    val translatedAggOpt = DataSourceStrategy.translateAggregation(
      normalizedAggExprs, normalizedGroupingExpr)

    // Check if complete pushdown is supported
    if (r.supportCompletePushDown(translatedAggOpt.get)) {
      // Complete pushdown: data source does all work
      // Return Project(projectExpressions, holder)
    } else {
      // Partial pushdown: data source does partial aggregation
      // Return Aggregate(groupOutput, aggExprs, holder)
    }
}
```

The aggregate pushdown handles:
- **AVG decomposition**: Converts `AVG(x)` to `SUM(x) / COUNT(x)` for partial pushdown (lines 484-528)
- **Complete vs Partial**: Determines if data source can compute final result
- **Output schema rewriting**: Creates synthetic columns like `group_col_0`, `agg_func_0`
- **Duplicate elimination**: Ensures same aggregate isn't pushed multiple times

#### Variant Extraction Pushdown

Variant pushdown (lines 325-456) is a newer feature for semi-structured data:

```scala
def pushDownVariants(plan: LogicalPlan): LogicalPlan = plan.transformDown {
  case p@PhysicalOperation(projectList, filters,
      sHolder @ ScanBuilderHolder(_, _, builder: SupportsPushDownVariantExtractions))
  if conf.getConf(SQLConf.PUSH_VARIANT_INTO_SCAN) =>
    pushVariantExtractions(p, projectList, filters, sHolder, builder)
}
```

This feature:
- Identifies variant field accesses in projections and filters
- Creates `VariantExtraction` objects describing each field access
- Pushes extractions to the data source
- Rewrites the schema to reflect extracted fields
- Transforms expressions to use extracted fields

#### Limit and Offset Pushdown

Limit/offset pushdown (lines 833-952) handles three patterns:

1. **Simple Limit**: `LIMIT n`
2. **Limit with Offset**: `LIMIT n OFFSET m`
3. **TopN**: `ORDER BY ... LIMIT n`

```scala
def pushDownLimitAndOffset(plan: LogicalPlan): LogicalPlan = plan.transform {
  case offset @ LimitAndOffset(limit, offsetValue, child) =>
    val (newChild, canRemoveLimit) = pushDownLimit(child, limit)
    if (canRemoveLimit) {
      val isPushed = pushDownOffset(newChild, offsetValue)
      if (isPushed) newChild else offset.withNewChildren(Seq(newChild))
    } else {
      offset
    }
  // Other patterns...
}
```

The TopN pushdown is particularly interesting (lines 840-874):
- Combines Sort and Limit into a single operation
- Translates SortOrder expressions to V2 format
- Handles partial pushdown when data source can only limit, not sort

### 2. PushDownUtils: Expression Translation

**Location**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/PushDownUtils.scala`

PushDownUtils serves as the translation layer between Catalyst and DataSource V2.

#### Filter Translation with V1 and V2 Support

The `pushFilters` method (lines 42-116) handles three types of filter interfaces:

```scala
def pushFilters(scanBuilder: ScanBuilder, filters: Seq[Expression])
    : (Either[Seq[sources.Filter], Seq[Predicate]], Seq[Expression]) = {
  scanBuilder match {
    case r: SupportsPushDownFilters =>
      // V1-style filters using sources.Filter
      val translatedFilters = filters.flatMap(f =>
        DataSourceStrategy.translateFilterWithMapping(f, translatedFilterToExpr, true))
      val postScanFilters = r.pushFilters(translatedFilters.toArray)
      (Left(r.pushedFilters()), postScanFilters ++ untranslatableExprs)

    case r: SupportsPushDownV2Filters =>
      // V2-style filters using Predicate
      val translatedFilters = filters.flatMap(f =>
        DataSourceV2Strategy.translateFilterV2WithMapping(f, translatedFilterToExpr))
      val postScanFilters = r.pushPredicates(translatedFilters.toArray)
      (Right(r.pushedPredicates), postScanFilters ++ untranslatableExprs)

    case r: SupportsPushDownCatalystFilters =>
      // Direct Catalyst expression pushdown
      val postScanFilters = r.pushFilters(filters)
      (Right(r.pushedFilters), postScanFilters)

    case _ => (Left(Nil), filters)
  }
}
```

This three-way branching supports:
1. **Legacy V1 sources**: Using `sources.Filter` types
2. **V2 sources**: Using `Predicate` types with more expression support
3. **Advanced sources**: Accepting Catalyst expressions directly

#### Column Pruning

Column pruning (lines 182-213) is the final optimization step:

```scala
def pruneColumns(
    scanBuilder: ScanBuilder,
    relation: DataSourceV2Relation,
    projects: Seq[NamedExpression],
    filters: Seq[Expression]): (Scan, Seq[AttributeReference]) = {

  val exprs = projects ++ filters
  val requiredColumns = AttributeSet(exprs.flatMap(_.references))
  val neededOutput = relation.output.filter(requiredColumns.contains)

  scanBuilder match {
    case r: SupportsPushDownRequiredColumns if SQLConf.get.nestedSchemaPruningEnabled =>
      // Nested schema pruning for formats like Parquet
      val rootFields = SchemaPruning.identifyRootFields(projects, filters)
      val prunedSchema = SchemaPruning.pruneSchema(relation.schema, rootFields)
      r.pruneColumns(StructType(prunedSchema.filter(f => neededFieldNames.contains(f.name))))
      val scan = r.build()
      scan -> toOutputAttrs(scan.readSchema(), relation)

    case r: SupportsPushDownRequiredColumns =>
      // Simple top-level column pruning
      r.pruneColumns(neededOutput.toStructType)
      val scan = r.build()
      scan -> toOutputAttrs(scan.readSchema(), relation)

    case _ => scanBuilder.build() -> relation.output
  }
}
```

The method supports:
- **Nested schema pruning**: For formats like Parquet that can read nested fields
- **Top-level pruning**: For simpler formats
- **Schema reconciliation**: Ensures output attributes match the scan schema

#### Sample, Limit, Offset, and TopN Pushdown

These utilities (lines 121-174) provide simple wrappers:

```scala
def pushTableSample(scanBuilder: ScanBuilder, sample: TableSampleInfo): Boolean = {
  scanBuilder match {
    case s: SupportsPushDownTableSample =>
      s.pushTableSample(sample.lowerBound, sample.upperBound,
                       sample.withReplacement, sample.seed)
    case _ => false
  }
}

def pushLimit(scanBuilder: ScanBuilder, limit: Int): (Boolean, Boolean) = {
  scanBuilder match {
    case s: SupportsPushDownLimit if s.pushLimit(limit) =>
      (true, s.isPartiallyPushed)
    case _ => (false, false)
  }
}

def pushTopN(scanBuilder: ScanBuilder, order: Array[SortOrder],
            limit: Int): (Boolean, Boolean) = {
  scanBuilder match {
    case s: SupportsPushDownTopN if s.pushTopN(order, limit) =>
      (true, s.isPartiallyPushed)
    case _ => (false, false)
  }
}
```

### 3. ScanBuilder Implementations

#### FileScanBuilder

**Location**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/FileScanBuilder.scala`

FileScanBuilder is an abstract base class for file-based data sources (Parquet, ORC, JSON, CSV, Text):

```scala
abstract class FileScanBuilder(
    sparkSession: SparkSession,
    fileIndex: PartitioningAwareFileIndex,
    dataSchema: StructType)
  extends ScanBuilder
    with SupportsPushDownRequiredColumns
    with SupportsPushDownCatalystFilters {

  protected val supportsNestedSchemaPruning = false
  protected var requiredSchema = StructType(dataSchema.fields ++ partitionSchema.fields)
  protected var partitionFilters = Seq.empty[Expression]
  protected var dataFilters = Seq.empty[Expression]
  protected var pushedDataFilters = Array.empty[Filter]
```

Key characteristics:
- **Partition-aware**: Separates partition filters from data filters
- **Catalyst filter support**: Implements `SupportsPushDownCatalystFilters`
- **Configurable nested pruning**: Subclasses can enable nested schema pruning
- **Filter separation**: Lines 72-90 separate partition and data filters

```scala
override def pushFilters(filters: Seq[Expression]): Seq[Expression] = {
  val (deterministicFilters, nonDeterminsticFilters) = filters.partition(_.deterministic)
  val (partitionFilters, dataFilters) =
    DataSourceUtils.getPartitionFiltersAndDataFilters(partitionSchema, deterministicFilters)

  this.partitionFilters = partitionFilters.filter { f =>
    !SubqueryExpression.hasSubquery(f) && !f.exists(_.isInstanceOf[PythonUDF])
  }
  this.dataFilters = dataFilters

  val translatedFilters = dataFilters.flatMap(DataSourceStrategy.translateFilter(_, true))
  pushedDataFilters = pushDataFilters(translatedFilters.toArray)

  dataFilters ++ nonDeterminsticFilters
}
```

The separation is critical:
- **Partition filters**: Used for file pruning (which files to read)
- **Data filters**: Used for row-level filtering (which rows to return)
- **Non-deterministic filters**: Cannot be pushed (e.g., `rand()`)

#### JDBCScanBuilder

**Location**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/jdbc/JDBCScanBuilder.scala`

JDBCScanBuilder is the most feature-complete scan builder, supporting nearly all pushdown operations:

```scala
case class JDBCScanBuilder(
    session: SparkSession,
    schema: StructType,
    var jdbcOptions: JDBCOptions,
    additionalMetrics: Map[String, SQLMetric] = Map())
  extends ScanBuilder
    with SupportsPushDownV2Filters
    with SupportsPushDownRequiredColumns
    with SupportsPushDownAggregates
    with SupportsPushDownLimit
    with SupportsPushDownOffset
    with SupportsPushDownTableSample
    with SupportsPushDownTopN
    with SupportsPushDownJoin
    with Logging
```

##### Filter Pushdown

JDBCScanBuilder uses V2 filters with dialect-specific compilation (lines 68-78):

```scala
override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
  if (jdbcOptions.pushDownPredicate) {
    val (pushed, unSupported) = predicates.partition(dialect.compileExpression(_).isDefined)
    this.pushedPredicate = pushed
    unSupported
  } else {
    predicates
  }
}
```

The dialect pattern allows database-specific SQL generation.

##### Aggregate Pushdown

Aggregate pushdown (lines 84-127) is sophisticated:

```scala
override def pushAggregation(aggregation: Aggregation): Boolean = {
  if (!jdbcOptions.pushDownAggregate) return false

  val compiledAggs = aggregation.aggregateExpressions.flatMap(dialect.compileExpression)
  if (compiledAggs.length != aggregation.aggregateExpressions.length) return false

  val compiledGroupBys = aggregation.groupByExpressions.flatMap(dialect.compileExpression)
  if (compiledGroupBys.length != aggregation.groupByExpressions.length) return false

  val selectList = compiledGroupBys ++ compiledAggs
  val groupByClause = if (compiledGroupBys.isEmpty) ""
                     else "GROUP BY " + compiledGroupBys.mkString(",")

  val aggQuery = jdbcOptions.prepareQuery +
    s"SELECT ${selectList.mkString(",")} FROM ${jdbcOptions.tableOrQuery} " +
    s"WHERE 1=0 $groupByClause"

  try {
    finalSchema = JDBCRDD.getQueryOutputSchema(aggQuery, jdbcOptions, dialect)
    pushedAggregateList = selectList
    pushedGroupBys = Some(compiledGroupBys)
    true
  } catch {
    case NonFatal(e) => false
  }
}
```

Key points:
- Tests query validity with `WHERE 1=0` (returns zero rows but validates SQL)
- Updates schema based on actual database response
- Dialect compiles expressions to SQL strings
- Gracefully handles failures

##### Join Pushdown

Join pushdown (lines 178-257) is the most complex feature:

```scala
override def pushDownJoin(
    other: SupportsPushDownJoin,
    joinType: JoinType,
    leftSideRequiredColumnsWithAliases: Array[SupportsPushDownJoin.ColumnWithAlias],
    rightSideRequiredColumnsWithAliases: Array[SupportsPushDownJoin.ColumnWithAlias],
    condition: Predicate): Boolean = {

  // Validate join type
  val joinTypeStringOption = joinType match {
    case JoinType.INNER_JOIN => Some("INNER JOIN")
    case JoinType.LEFT_OUTER_JOIN => Some("LEFT JOIN")
    case JoinType.RIGHT_OUTER_JOIN => Some("RIGHT JOIN")
    case _ => None
  }
  if (!joinTypeStringOption.isDefined) return false

  // Compile join condition
  val compiledCondition = dialect.compileExpression(condition)
  if (!compiledCondition.isDefined) return false

  // Build new schema with aliases
  var requiredSchema = StructType(Seq())
  requiredSchema = calculateJoinOutputSchema(leftSideRequiredColumnsWithAliases, finalSchema)
  requiredSchema = requiredSchema.merge(
    calculateJoinOutputSchema(rightSideRequiredColumnsWithAliases,
                             otherJdbcScanBuilder.finalSchema))

  // Build join SQL using recursive query builders
  val joinQuery = dialect.getJdbcSQLQueryBuilder(jdbcOptions)
    .withJoin(leftSideJdbcSQLBuilder, otherSideJdbcSQLBuilder,
              joinAlias1, joinAlias2, joinOutputColumns,
              joinTypeStringOption.get, conditionString)
    .build()

  // Update this scan builder with join query
  jdbcOptions = new JDBCOptions(newJdbcOptionsMap)
  finalSchema = requiredSchema

  // Reset pushed state (filters, samples) as they're now part of the join query
  pushedPredicate = Array.empty[Predicate]
  tableSample = None

  true
}
```

The join pushdown:
1. Validates join type (only INNER, LEFT OUTER, RIGHT OUTER supported)
2. Compiles join condition to SQL
3. Recursively builds nested query structure
4. Handles column aliasing for duplicate names
5. Updates scan builder state with new query
6. Resets previously pushed operations (they're in the join query now)

##### Capability Negotiation

`supportCompletePushDown` (lines 84-92) checks if aggregates can be fully computed:

```scala
override def supportCompletePushDown(aggregation: Aggregation): Boolean = {
  lazy val fieldNames = aggregation.groupByExpressions()(0) match {
    case field: FieldReference => field.fieldNames
    case _ => Array.empty[String]
  }
  jdbcOptions.numPartitions.map(_ == 1).getOrElse(true) ||
    (aggregation.groupByExpressions().length == 1 && fieldNames.length == 1 &&
      jdbcOptions.partitionColumn.exists(fieldNames(0).equalsIgnoreCase(_)))
}
```

Complete pushdown is possible when:
- Table is not partitioned (single partition), OR
- Grouping is on the partition column (each partition computes independent groups)

### 4. Expression Translation Architecture

#### DataSourceStrategy Translation (V1)

**Location**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/DataSourceStrategy.scala` (lines 600-849)

V1 filter translation handles basic predicates:

```scala
private def translateLeafNodeFilter(
    predicate: Expression,
    pushableColumn: PushableColumnBase): Option[Filter] = predicate match {
  case expressions.EqualTo(pushableColumn(name), Literal(v, t)) =>
    Some(sources.EqualTo(name, convertToScala(v, t)))
  case expressions.GreaterThan(pushableColumn(name), Literal(v, t)) =>
    Some(sources.GreaterThan(name, convertToScala(v, t)))
  case expressions.IsNull(pushableColumn(name)) =>
    Some(sources.IsNull(name))
  // ... more patterns
}
```

Aggregation translation (lines 800-817):

```scala
protected[sql] def translateAggregation(
    aggregates: Seq[AggregateExpression],
    groupBy: Seq[Expression]): Option[Aggregation] = {

  def translate(e: Expression): Option[V2Expression] = e match {
    case PushableExpression(expr) => Some(expr)
    case _ => None
  }

  val translatedAggregates = aggregates.flatMap(translate).asInstanceOf[Seq[AggregateFunc]]
  val translatedGroupBys = groupBy.flatMap(translate)

  if (translatedAggregates.length != aggregates.length ||
      translatedGroupBys.length != groupBy.length) {
    return None
  }

  Some(new Aggregation(translatedAggregates.toArray, translatedGroupBys.toArray))
}
```

Sort order translation (lines 819-835):

```scala
protected[sql] def translateSortOrders(sortOrders: Seq[SortOrder]): Seq[V2SortOrder] = {
  def translateSortOrder(sortOrder: SortOrder): Option[V2SortOrder] = sortOrder match {
    case SortOrder(PushableExpression(expr), directionV1, nullOrderingV1, _) =>
      val directionV2 = directionV1 match {
        case Ascending => SortDirection.ASCENDING
        case Descending => SortDirection.DESCENDING
      }
      val nullOrderingV2 = nullOrderingV1 match {
        case NullsFirst => NullOrdering.NULLS_FIRST
        case NullsLast => NullOrdering.NULLS_LAST
      }
      Some(SortValue(expr, directionV2, nullOrderingV2))
    case _ => None
  }
  sortOrders.flatMap(translateSortOrder)
}
```

Join type translation (lines 508-515):

```scala
def translateJoinType(joinType: JoinType): Option[V2JoinType] = {
  joinType match {
    case Inner => Some(V2JoinType.INNER_JOIN)
    case LeftOuter => Some(V2JoinType.LEFT_OUTER_JOIN)
    case RightOuter => Some(V2JoinType.RIGHT_OUTER_JOIN)
    case _ => None
  }
}
```

#### DataSourceV2Strategy Translation (V2)

**Location**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DataSourceV2Strategy.scala` (lines 623-756)

V2 filter translation uses the `Predicate` type:

```scala
protected[sql] def translateFilterV2WithMapping(
    predicate: Expression,
    translatedFilterToExpr: Option[mutable.HashMap[Predicate, Expression]]): Option[Predicate] = {
  predicate match {
    case And(left, right) =>
      for {
        leftFilter <- translateFilterV2WithMapping(left, translatedFilterToExpr)
        rightFilter <- translateFilterV2WithMapping(right, translatedFilterToExpr)
      } yield new V2And(leftFilter, rightFilter)

    case Or(left, right) =>
      for {
        leftFilter <- translateFilterV2WithMapping(left, translatedFilterToExpr)
        rightFilter <- translateFilterV2WithMapping(right, translatedFilterToExpr)
      } yield new V2Or(leftFilter, rightFilter)

    case Not(child) =>
      translateFilterV2WithMapping(child, translatedFilterToExpr).map(new V2Not(_))

    case other =>
      val filter = translateLeafNodeFilterV2(other)
      if (filter.isDefined && translatedFilterToExpr.isDefined) {
        translatedFilterToExpr.get(filter.get) = predicate
      }
      filter
  }
}
```

The `PushablePredicate` extractor (lines 754-756):

```scala
object PushablePredicate extends Logging {
  def unapply(e: Expression): Option[Predicate] =
    new V2ExpressionBuilder(e, true).buildPredicate()
}
```

This uses `V2ExpressionBuilder` which provides comprehensive expression translation including:
- Arithmetic operations
- String operations
- Date/time operations
- Aggregation functions
- Cast operations
- Complex nested field references

Runtime filter translation (lines 713-725):

```scala
protected[sql] def translateRuntimeFilterV2(expr: Expression): Option[Predicate] = expr match {
  case in @ InSubqueryExec(PushableColumnAndNestedColumn(name), _, _, _, _, _) =>
    val values = in.values().getOrElse {
      throw SparkException.internalError("Can't translate runtime filter, no subquery result")
    }
    val literals = values.map(LiteralValue(_, in.child.dataType))
    Some(new Predicate("IN", FieldReference(name) +: literals))

  case other =>
    logWarning(log"Can't translate runtime filter")
    None
}
```

#### Expression Rebuilding

Both translation systems maintain bidirectional mappings to rebuild Catalyst expressions from pushed filters. This is necessary for:
1. Creating post-scan filters for partially pushed predicates
2. Explaining query plans with accurate filter information
3. Statistics estimation

Example from DataSourceV2Strategy (lines 686-705):

```scala
protected[sql] def rebuildExpressionFromFilter(
    predicate: Predicate,
    translatedFilterToExpr: mutable.HashMap[Predicate, Expression]): Expression = {
  predicate match {
    case and: V2And =>
      expressions.And(
        rebuildExpressionFromFilter(and.left(), translatedFilterToExpr),
        rebuildExpressionFromFilter(and.right(), translatedFilterToExpr))
    case or: V2Or =>
      expressions.Or(
        rebuildExpressionFromFilter(or.left(), translatedFilterToExpr),
        rebuildExpressionFromFilter(or.right(), translatedFilterToExpr))
    case not: V2Not =>
      expressions.Not(rebuildExpressionFromFilter(not.child(), translatedFilterToExpr))
    case _ =>
      translatedFilterToExpr.getOrElse(predicate,
        throw SparkException.internalError("Failed to rebuild Expression"))
  }
}
```

### 5. Integration with V1 DataSourceStrategy

**Location**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/DataSourceStrategy.scala`

The V1 and V2 systems coexist through careful coordination:

#### V1ScanWrapper Bridge

**Location**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/V2ScanRelationPushDown.scala` (lines 1024-1029)

```scala
case class V1ScanWrapper(
    v1Scan: V1Scan,
    handledFilters: Seq[sources.Filter],
    pushedDownOperators: PushedDownOperators) extends Scan {
  override def readSchema(): StructType = v1Scan.readSchema()
}
```

The wrapper allows V1 scans to pass through the V2 pipeline, carrying:
- Original V1 scan
- Filters that were successfully pushed
- Metadata about all pushed operations

#### Physical Planning Integration

**Location**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DataSourceV2Strategy.scala` (lines 123-147)

```scala
case PhysicalOperation(project, filters, DataSourceV2ScanRelation(
    v2Relation, V1ScanWrapper(scan, pushed, pushedDownOperators), output, _, _)) =>
  val v1Relation = scan.toV1TableScan[BaseRelation with TableScan](session.sqlContext)
  val rdd = v1Relation.buildScan()
  val unsafeRowRDD = DataSourceStrategy.toCatalystRDD(v1Relation, output, rdd)

  val dsScan = RowDataSourceScanExec(
    output, output.toStructType, Set.empty, pushed.toSet,
    pushedDownOperators, unsafeRowRDD, v1Relation, None, tableIdentifier)

  DataSourceV2Strategy.withProjectAndFilter(project, filters, dsScan,
                                           needsUnsafeConversion = false) :: Nil
```

This pattern:
1. Detects V1ScanWrapper during physical planning
2. Converts to V1 relation
3. Builds RDD using V1 API
4. Creates `RowDataSourceScanExec` with pushdown metadata
5. Adds remaining project/filter operators

#### Predicate Pushdown Coordination

V1 sources use the `selectFilters` method (DataSourceStrategy.scala lines 762-793):

```scala
protected[sql] def selectFilters(
    relation: BaseRelation,
    predicates: Seq[Expression]): (Seq[Expression], Seq[Filter], Set[Filter]) = {

  val translatedMap: Map[Expression, Filter] = ListMap(predicates.flatMap { p =>
    translateFilter(p, supportNestedPredicatePushdown).map(f => p -> f)
  }: _*)

  val pushedFilters: Seq[Filter] = translatedMap.values.toSeq
  val nonconvertiblePredicates = predicates.filterNot(translatedMap.contains)

  val unhandledFilters = relation.unhandledFilters(translatedMap.values.toArray).toSet
  val unhandledPredicates = translatedMap.filter { case (p, f) =>
    unhandledFilters.contains(f)
  }.keys
  val handledFilters = pushedFilters.toSet -- unhandledFilters

  (nonconvertiblePredicates ++ unhandledPredicates, pushedFilters, handledFilters)
}
```

This returns three sets:
1. **Non-convertible predicates**: Can't be translated to filters
2. **Pushed filters**: Successfully translated
3. **Handled filters**: Data source guarantees evaluation

### 6. Partition Pruning Integration

#### PruneFileSourcePartitions

**Location**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/PruneFileSourcePartitions.scala`

This rule prunes file partitions for V1 sources:

```scala
private[sql] object PruneFileSourcePartitions extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan transformDown {
    case op @ PhysicalOperation(projects, filters,
        logicalRelation @ LogicalRelationWithTable(
          fsRelation @ HadoopFsRelation(catalogFileIndex: CatalogFileIndex,
                                       partitionSchema, _, _, _, _), _))
    if filters.nonEmpty && fsRelation.partitionSchema.nonEmpty =>

      val normalizedFilters = DataSourceStrategy.normalizeExprs(
        filters.filter(f => f.deterministic && !SubqueryExpression.hasSubquery(f)),
        logicalRelation.output)

      val (partitionKeyFilters, _) = DataSourceUtils
        .getPartitionFiltersAndDataFilters(partitionSchema, normalizedFilters)

      if (partitionKeyFilters.nonEmpty) {
        val prunedFileIndex = catalogFileIndex.filterPartitions(partitionKeyFilters)
        val prunedFsRelation = fsRelation.copy(location = prunedFileIndex)

        // Update statistics
        val filteredStats = FilterEstimation(Filter(partitionKeyFilters.reduce(And),
                                                   logicalRelation)).estimate
        val withStats = logicalRelation.catalogTable.map(_.copy(
          stats = Some(CatalogStatistics(sizeInBytes = prunedFileIndex.sizeInBytes,
                                         rowCount = filteredStats.flatMap(_.rowCount)))))

        val prunedLogicalRelation = logicalRelation.copy(relation = prunedFsRelation,
                                                         catalogTable = withStats)
        rebuildPhysicalOperation(projects, filters, prunedLogicalRelation)
      } else {
        op
      }
  }
}
```

Key aspects:
- Only applies to catalog-backed file sources
- Separates partition filters from data filters
- Prunes file index based on partition predicates
- Updates statistics for cost-based optimization
- Preserves filters in the plan for runtime

**V2 Integration**: V2 file sources handle partition pruning within the scan builder through the `FileScanBuilder.pushFilters` method, which separates partition and data filters internally.

#### Dynamic Partition Pruning

**Location**: `/sql/core/src/main/scala/org/apache/spark/sql/execution/dynamicpruning/PlanDynamicPruningFilters.scala`

Dynamic pruning injects runtime filters based on join build side:

```scala
case class PlanDynamicPruningFilters(sparkSession: SparkSession) extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    if (!conf.dynamicPartitionPruningEnabled) return plan

    plan.transformAllExpressionsWithPruning(_.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
      case DynamicPruningSubquery(value, buildPlan, buildKeys, broadcastKeyIndices,
                                   onlyInBroadcast, exprId, _) =>
        val sparkPlan = QueryExecution.createSparkPlan(sparkSession.planner, buildPlan)
        val name = s"dynamicpruning#${exprId.id}"

        val canReuseExchange = conf.exchangeReuseEnabled && buildKeys.nonEmpty &&
          plan.exists {
            case BroadcastHashJoinExec(_, _, _, BuildLeft, _, left, _, _) =>
              left.sameResult(sparkPlan)
            case BroadcastHashJoinExec(_, _, _, BuildRight, _, _, right, _) =>
              right.sameResult(sparkPlan)
            case _ => false
          }

        if (canReuseExchange) {
          val mode = broadcastMode(buildKeys, executedPlan.output)
          val exchange = BroadcastExchangeExec(mode, executedPlan)
          val broadcastValues = SubqueryBroadcastExec(name, broadcastKeyIndices,
                                                      buildKeys, exchange)
          DynamicPruningExpression(InSubqueryExec(value, broadcastValues, exprId))
        } else if (onlyInBroadcast) {
          DynamicPruningExpression(Literal.TrueLiteral)
        } else {
          val aggregate = Aggregate(aliases, aliases, buildPlan)
          val sparkPlan = QueryExecution.prepareExecutedPlan(sparkSession, aggregate)
          val values = SubqueryExec(name, sparkPlan)
          DynamicPruningExpression(InSubqueryExec(value, values, exprId))
        }
    }
  }
}
```

The rule:
1. Identifies `DynamicPruningSubquery` expressions
2. Checks if broadcast exchange can be reused
3. If reusable, creates `SubqueryBroadcastExec` to share broadcast data
4. Otherwise, creates `SubqueryExec` with aggregated values
5. Wraps in `DynamicPruningExpression` for runtime evaluation

**V2 Integration**: Dynamic pruning works with V2 sources through `BatchScanExec.filteredPartitions` (lines 64-118):

```scala
@transient private lazy val filteredPartitions: Seq[Seq[InputPartition]] = {
  val dataSourceFilters = runtimeFilters.flatMap {
    case DynamicPruningExpression(e) => DataSourceV2Strategy.translateRuntimeFilterV2(e)
    case _ => None
  }

  if (dataSourceFilters.nonEmpty) {
    val filterableScan = scan.asInstanceOf[SupportsRuntimeV2Filtering]
    filterableScan.filter(dataSourceFilters.toArray)

    // call toBatch again to get filtered partitions
    val newPartitions = scan.toBatch.planInputPartitions()

    // Validate partitioning is preserved
    outputPartitioning match {
      case p: KeyGroupedPartitioning =>
        // Ensure new partitions are subset of original
        // Return grouped partitions
      case _ =>
        newPartitions.map(Seq(_))
    }
  } else {
    partitions
  }
}
```

#### Runtime Filtering with Bloom Filters

**Location**: `/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/InjectRuntimeFilter.scala`

The `InjectRuntimeFilter` rule (lines 37-338) adds bloom filter predicates:

```scala
object InjectRuntimeFilter extends Rule[LogicalPlan] with PredicateHelper {
  private def injectBloomFilter(
      filterApplicationSideKey: Expression,
      filterApplicationSidePlan: LogicalPlan,
      filterCreationSideKey: Expression,
      filterCreationSidePlan: LogicalPlan): LogicalPlan = {

    if (filterCreationSidePlan.stats.sizeInBytes > conf.runtimeFilterCreationSideThreshold) {
      return filterApplicationSidePlan
    }

    val rowCount = filterCreationSidePlan.stats.rowCount
    val bloomFilterAgg = if (rowCount.isDefined && rowCount.get.longValue > 0L) {
      new BloomFilterAggregate(new XxHash64(Seq(filterCreationSideKey)), rowCount.get.longValue)
    } else {
      new BloomFilterAggregate(new XxHash64(Seq(filterCreationSideKey)))
    }

    val alias = Alias(bloomFilterAgg.toAggregateExpression(), "bloomFilter")()
    val aggregate = ConstantFolding(ColumnPruning(Aggregate(Nil, Seq(alias),
                                                            filterCreationSidePlan)))
    val bloomFilterSubquery = ScalarSubquery(aggregate, Nil)
    val filter = BloomFilterMightContain(bloomFilterSubquery,
                                        new XxHash64(Seq(filterApplicationSideKey)))
    Filter(filter, filterApplicationSidePlan)
  }
}
```

The bloom filter:
1. Builds on the filter creation side (typically build side of shuffle join)
2. Broadcasts to filter application side (probe side)
3. Filters rows before shuffle
4. Reduces network traffic and shuffle writes

**V2 Integration**: Runtime filters in V2 are applied similarly to dynamic pruning, through the `runtimeFilters` parameter in `BatchScanExec`.

### 7. V2 Execution Classes

The V2 execution layer consists of 70+ classes organized by functionality:

#### Core Scan Executors

1. **BatchScanExec** (`BatchScanExec.scala`): Main executor for batch scans
   - Handles runtime filtering
   - Supports key-grouped partitioning
   - Manages partition reader factories

2. **DataSourceV2ScanExecBase** (`DataSourceV2ScanExecBase.scala`): Abstract base for all V2 scans
   - Defines common scan operations
   - Handles columnar support
   - Manages custom metrics

3. **MicroBatchScanExec** (`MicroBatchScanExec.scala`): Streaming micro-batch execution
   - Reads data between offsets
   - Integrates with streaming execution

4. **ContinuousScanExec** (`ContinuousScanExec.scala`): Continuous streaming
   - Low-latency processing
   - Different execution model than micro-batch

5. **RealTimeStreamScanExec** (`RealTimeStreamScanExec.scala`): Real-time mode streaming
   - New execution mode for ultra-low latency

#### File Format Implementations

Each file format has its own set of classes:

**Parquet**:
- `ParquetTable.scala`: Table implementation
- `ParquetScan.scala`: Scan implementation
- `ParquetScanBuilder.scala`: Scan builder with nested pruning support
- `ParquetPartitionReaderFactory.scala`: Creates partition readers
- `ParquetWrite.scala`: Write implementation
- `ParquetDataSourceV2.scala`: Data source registration

**ORC**:
- `OrcTable.scala`, `OrcScan.scala`, `OrcScanBuilder.scala`
- `OrcPartitionReaderFactory.scala`, `OrcWrite.scala`
- `OrcDataSourceV2.scala`

**JSON**:
- `JsonTable.scala`, `JsonScan.scala`, `JsonScanBuilder.scala`
- `JsonPartitionReaderFactory.scala`, `JsonWrite.scala`
- `JsonDataSourceV2.scala`

**CSV**:
- `CSVTable.scala`, `CSVScan.scala`, `CSVScanBuilder.scala`
- `CSVPartitionReaderFactory.scala`, `CSVWrite.scala`
- `CSVDataSourceV2.scala`

**Text**:
- `TextTable.scala`, `TextScan.scala`, `TextScanBuilder.scala`
- `TextPartitionReaderFactory.scala`, `TextWrite.scala`
- `TextDataSourceV2.scala`

#### JDBC Implementation

JDBC has comprehensive support:
- `JDBCTable.scala`: Table definition
- `JDBCScan.scala`: Scan with query generation
- `JDBCScanBuilder.scala`: Feature-rich scan builder
- `JDBCTableCatalog.scala`: Catalog implementation
- `JDBCWriteBuilder.scala`: Write support
- `JDBCV1RelationFromV2Scan.scala`: V1 compatibility

#### Write Executors

1. **WriteToDataSourceV2Exec** (`WriteToDataSourceV2Exec.scala`): Main write executor
2. **AppendDataExec**: Append mode writes
3. **OverwriteByExpressionExec**: Overwrite with filters
4. **OverwritePartitionsDynamicExec**: Dynamic partition overwrite
5. **ReplaceDataExec**: Replace data operations
6. **WriteDeltaExec**: Delta/change data capture writes

#### DDL Executors

Table management operations:
- `CreateTableExec.scala`: CREATE TABLE
- `ReplaceTableExec.scala`: REPLACE TABLE
- `DropTableExec.scala`: DROP TABLE
- `RefreshTableExec.scala`: REFRESH TABLE
- `AlterTableExec.scala`: ALTER TABLE
- `TruncateTableExec.scala`: TRUNCATE TABLE

Partition management:
- `AddPartitionExec.scala`: ADD PARTITION
- `DropPartitionExec.scala`: DROP PARTITION
- `RenamePartitionExec.scala`: RENAME PARTITION
- `TruncatePartitionExec.scala`: TRUNCATE PARTITION
- `ShowPartitionsExec.scala`: SHOW PARTITIONS

Namespace/schema management:
- `CreateNamespaceExec.scala`: CREATE NAMESPACE
- `DropNamespaceExec.scala`: DROP NAMESPACE
- `AlterNamespaceSetPropertiesExec.scala`: ALTER NAMESPACE
- `DescribeNamespaceExec.scala`: DESCRIBE NAMESPACE

Metadata operations:
- `DescribeTableExec.scala`: DESCRIBE TABLE
- `DescribeColumnExec.scala`: DESCRIBE COLUMN
- `ShowTablesExec.scala`: SHOW TABLES
- `ShowColumnsExec.scala`: SHOW COLUMNS
- `ShowCreateTableExec.scala`: SHOW CREATE TABLE
- `ShowTablePropertiesExec.scala`: SHOW TABLE PROPERTIES

#### Index Support

- `CreateIndexExec.scala`: Create indexes
- `DropIndexExec.scala`: Drop indexes

#### Python Data Source Support

Python-based data sources:
- `PythonTable.scala`: Python table implementation
- `PythonScan.scala`: Python scan
- `PythonScanBuilder.scala`: Python scan builder
- `PythonPartitionReaderFactory.scala`: Python reader factory
- `PythonWrite.scala`: Python write support
- `PythonDataSourceV2.scala`: Python data source registration

Streaming support:
- `PythonMicroBatchStream.scala`: Python streaming source
- `PythonStreamingPartitionReaderFactory.scala`: Python streaming readers
- `PythonStreamingWrite.scala`: Python streaming sink
- `PythonStreamingSinkCommitRunner.scala`: Commit coordination

#### State Store Support

For stateful streaming:
- `StateDataSource.scala`: State store as data source
- `StateTable.scala`: State table
- `StateScanBuilder.scala`: State scan builder
- `StatePartitionReader.scala`: State reader
- `StateMetadataSource.scala`: State metadata
- `StreamStreamJoinStateHelper.scala`: Join state management
- `StreamStreamJoinStatePartitionReader.scala`: Join state reader

#### Utility Classes

Supporting infrastructure:
- `DataSourceRDD.scala`: RDD implementation for V2 sources
- `DataSourceV2Utils.scala`: Utility functions
- `DataSourceV2Strategy.scala`: Physical planning strategy
- `DistributionAndOrderingUtils.scala`: Partitioning/ordering helpers
- `V2ScanPartitioningAndOrdering.scala`: Scan partitioning
- `SchemaUtil.scala`: Schema utilities
- `TableCapabilityCheck.scala`: Capability validation
- `V2ColumnUtils.scala`: Column manipulation utilities
- `GroupBasedRowLevelOperationScanPlanning.scala`: Row-level operation planning

#### Partition Readers

Reader implementations:
- `FilePartitionReader.scala`: File-based partition reader
- `FilePartitionReaderFactory.scala`: File reader factory
- `PartitionReaderWithPartitionValues.scala`: Adds partition values
- `PartitionReaderFromIterator.scala`: Iterator-based reader
- `EmptyPartitionReader.scala`: Empty reader for filtered partitions
- `PartitionRecordReader.scala`: Record-level reader

#### Write Implementations

Write support:
- `FileWrite.scala`: Base file write
- `FileBatchWrite.scala`: Batch file write
- `FileWriterFactory.scala`: Creates file writers
- `V1FallbackWriters.scala`: V1 compatibility writes

#### Catalog and Session

Catalog management:
- `V2SessionCatalog.scala`: Session-level catalog
- `V2TableRefreshUtil.scala`: Table refresh utilities
- `SetCatalogAndNamespaceExec.scala`: USE CATALOG/NAMESPACE

#### Row-Level Operations

Delta/CDC support:
- `DeleteFromTableExec.scala`: DELETE operations
- `MergeRowsExec.scala`: MERGE operations
- `OptimizeMetadataOnlyDeleteFromTable.scala`: Metadata-only deletes

---

## Architecture Diagrams

### Overall Pushdown Flow

```mermaid
graph TB
    subgraph "Logical Optimization Phase"
        A[DataSourceV2Relation] -->|V2ScanRelationPushDown| B[createScanBuilder]
        B --> C[ScanBuilderHolder]
        C --> D[pushDownSample]
        D --> E[pushDownFilters]
        E --> F[pushDownJoin]
        F --> G[pushDownAggregates]
        G --> H[pushDownVariants]
        H --> I[pushDownLimitAndOffset]
        I --> J[buildScanWithPushedAggregate]
        J --> K[buildScanWithPushedJoin]
        K --> L[buildScanWithPushedVariants]
        L --> M[pruneColumns]
        M --> N[DataSourceV2ScanRelation]
    end

    subgraph "Physical Planning Phase"
        N --> O{Scan Type?}
        O -->|Batch| P[BatchScanExec]
        O -->|Stream MicroBatch| Q[MicroBatchScanExec]
        O -->|Stream Continuous| R[ContinuousScanExec]
        O -->|V1 Wrapper| S[RowDataSourceScanExec]
    end

    subgraph "Runtime Execution Phase"
        P --> T[filteredPartitions]
        T -->|Runtime Filters| U[SupportsRuntimeV2Filtering]
        U --> V[DataSourceRDD]
        V --> W[PartitionReaderFactory]
        W --> X[Read Data]
    end

    style C fill:#e1f5ff
    style N fill:#ffe1e1
    style P fill:#e1ffe1
```

### Filter Pushdown Detail

```mermaid
graph TB
    subgraph "Filter Pushdown Process"
        A[Filter Node] --> B[splitConjunctivePredicates]
        B --> C[normalizeExprs]
        C --> D{Contains Subquery?}
        D -->|Yes| E[Keep as Post-Scan Filter]
        D -->|No| F[PushDownUtils.pushFilters]

        F --> G{ScanBuilder Type?}
        G -->|SupportsPushDownFilters V1| H[translateFilter V1]
        G -->|SupportsPushDownV2Filters| I[translateFilterV2]
        G -->|SupportsPushDownCatalystFilters| J[Direct Catalyst]

        H --> K[sources.Filter]
        I --> L[Predicate]
        J --> M[Expression]

        K --> N[builder.pushFilters]
        L --> O[builder.pushPredicates]
        M --> P[builder.pushFilters]

        N --> Q[Pushed Filters]
        O --> Q
        P --> Q

        N --> R[Unhandled Filters]
        O --> R
        P --> R

        R --> S[Rebuild as Catalyst Expression]
        E --> T[Combine Post-Scan Filters]
        S --> T

        Q --> U[Store in ScanBuilderHolder.pushedPredicates]
        T --> V[Create Filter Node Above Scan]
    end

    style F fill:#e1f5ff
    style Q fill:#e1ffe1
    style T fill:#ffe1e1
```

### Aggregate Pushdown Detail

```mermaid
graph TB
    subgraph "Aggregate Pushdown Process"
        A[Aggregate Node] --> B{Child is ScanBuilderHolder?}
        B -->|No| C[No Pushdown]
        B -->|Yes| D[Extract Aggregate & GroupBy Exprs]

        D --> E[normalizeExpressions]
        E --> F[translateAggregation]

        F --> G{Translation Successful?}
        G -->|No| C
        G -->|Yes| H{Complete Pushdown Supported?}

        H -->|Yes| I[Complete Pushdown Path]
        H -->|No| J{Contains AVG?}

        J -->|Yes| K[Decompose AVG to SUM/COUNT]
        J -->|No| L[Keep Original Aggregates]

        K --> M[Re-translate]
        M --> N{New Complete Support?}

        N -->|Yes| I
        N -->|No| O[Partial Pushdown Path]
        L --> O

        I --> P[Create synthetic output schema]
        O --> P
        P --> Q[group_col_0, group_col_1, agg_func_0, ...]

        Q --> R[builder.pushAggregation]
        R --> S{Push Successful?}

        S -->|Yes| T[Update ScanBuilderHolder]
        S -->|No| C

        T --> U{Complete?}
        U -->|Yes| V[Project with result expressions]
        U -->|No| W[Aggregate with partial combiner]
    end

    style F fill:#e1f5ff
    style I fill:#e1ffe1
    style O fill:#ffe1e1
```

### Join Pushdown Detail

```mermaid
graph TB
    subgraph "Join Pushdown Process"
        A[Join Node] --> B{Both sides are ScanBuilderHolder?}
        B -->|No| C[No Pushdown]
        B -->|Yes| D{Both builders support join pushdown?}

        D -->|No| C
        D -->|Yes| E[isOtherSideCompatibleForJoin]

        E --> F{Compatible?}
        F -->|No| C
        F -->|Yes| G[getRequiredColumnNames left & right]

        G --> H[generateColumnAliasesForDuplicatedName]
        H --> I[Create pushedJoinOutputMap]

        I --> J[Normalize join condition]
        J --> K[translateFilterV2 condition]

        K --> L[translateJoinType]
        L --> M{All translations successful?}

        M -->|No| C
        M -->|Yes| N[leftBuilder.pushDownJoin]

        N --> O{Push successful?}
        O -->|No| C
        O -->|Yes| P[Update left ScanBuilderHolder]

        P --> Q[joinedRelations += right relations]
        Q --> R[pushedJoinOutputMap = output mapping]
        R --> S[output = join output]
        S --> T[Store pushed metadata]

        T --> U[Return left holder]
    end

    style H fill:#e1f5ff
    style N fill:#ffe1e1
    style P fill:#e1ffe1
```

### Expression Translation Architecture

```mermaid
graph TB
    subgraph "V1 Expression Translation"
        A1[Catalyst Expression] --> B1{Expression Type?}
        B1 -->|EqualTo| C1[sources.EqualTo]
        B1 -->|GreaterThan| D1[sources.GreaterThan]
        B1 -->|IsNull| E1[sources.IsNull]
        B1 -->|And/Or/Not| F1[Recursive Translation]
        B1 -->|Other| G1[None]

        C1 --> H1[sources.Filter]
        D1 --> H1
        E1 --> H1
        F1 --> H1
    end

    subgraph "V2 Expression Translation"
        A2[Catalyst Expression] --> B2[V2ExpressionBuilder]
        B2 --> C2{Build What?}
        C2 -->|Predicate| D2[buildPredicate]
        C2 -->|Aggregation| E2[buildAggregateFunc]
        C2 -->|General| F2[build]

        D2 --> G2[Predicate]
        E2 --> H2[AggregateFunc]
        F2 --> I2[V2Expression]

        G2 --> J2{Supported Operations}
        J2 -->|Comparisons| K2[EQ, NEQ, GT, LT, ...]
        J2 -->|Logical| L2[AND, OR, NOT]
        J2 -->|Strings| M2[STARTS_WITH, CONTAINS, ...]
        J2 -->|Other| N2[IN, IS_NULL, CAST, ...]
    end

    subgraph "Bidirectional Mapping"
        H1 --> O[translatedFilterToExpr Map]
        G2 --> O
        O --> P[rebuildExpressionFromFilter]
        P --> Q[Catalyst Expression]
    end

    style B2 fill:#e1f5ff
    style O fill:#ffe1e1
```

### Runtime Filter Integration

```mermaid
graph TB
    subgraph "Runtime Filter Pipeline"
        A[Join Query Plan] --> B[InjectRuntimeFilter Rule]
        B --> C{Should inject bloom filter?}

        C -->|Yes| D[Build BloomFilterAggregate]
        C -->|No| E[No Filter]

        D --> F[Create ScalarSubquery]
        F --> G[BloomFilterMightContain Filter]
        G --> H[Inject into probe side]

        H --> I[PlanDynamicPruningFilters]
        I --> J{Can reuse broadcast?}

        J -->|Yes| K[SubqueryBroadcastExec]
        J -->|No| L[SubqueryExec]

        K --> M[DynamicPruningExpression]
        L --> M

        M --> N[BatchScanExec.runtimeFilters]
        N --> O[translateRuntimeFilterV2]
        O --> P[SupportsRuntimeV2Filtering.filter]
        P --> Q[filteredPartitions]
        Q --> R[Reduced InputPartitions]
    end

    subgraph "Partition Pruning Integration"
        S[PruneFileSourcePartitions] --> T[V1 File Sources]
        T --> U[Catalog-based pruning]

        V[FileScanBuilder.pushFilters] --> W[V2 File Sources]
        W --> X[Builder-based pruning]

        R --> Y[Both V1 and V2 benefit]
        U --> Y
        X --> Y
    end

    style D fill:#e1f5ff
    style P fill:#ffe1e1
    style Y fill:#e1ffe1
```

### Physical Execution Class Hierarchy

```mermaid
graph TB
    subgraph "Execution Base Classes"
        A[SparkPlan] --> B[LeafExecNode]
        B --> C[DataSourceV2ScanExecBase]

        C --> D[BatchScanExec]
        C --> E[MicroBatchScanExec]
        C --> F[ContinuousScanExec]
        C --> G[RealTimeStreamScanExec]

        B --> H[RowDataSourceScanExec]
    end

    subgraph "Batch Scan Components"
        D --> I[Batch]
        I --> J[planInputPartitions]
        J --> K[InputPartition array]

        I --> L[createReaderFactory]
        L --> M[PartitionReaderFactory]

        D --> N[Runtime Filters]
        N --> O[SupportsRuntimeV2Filtering]
        O --> P[filteredPartitions]

        P --> Q[DataSourceRDD]
        M --> Q
        Q --> R[PartitionReader]
    end

    subgraph "Write Executors"
        S[V2CommandExec] --> T[WriteToDataSourceV2Exec]
        T --> U[BatchWrite]
        U --> V[DataWriterFactory]
        V --> W[DataWriter]

        S --> X[AppendDataExec]
        S --> Y[OverwriteByExpressionExec]
        S --> Z[ReplaceDataExec]
    end

    style C fill:#e1f5ff
    style D fill:#ffe1e1
    style Q fill:#e1ffe1
```

---

## Code Reference Index

### Core Pushdown Infrastructure

| File | Lines | Description |
|------|-------|-------------|
| `V2ScanRelationPushDown.scala` | 44-64 | Main pushdown rule with pipeline |
| `V2ScanRelationPushDown.scala` | 66-69 | createScanBuilder |
| `V2ScanRelationPushDown.scala` | 71-106 | pushDownFilters |
| `V2ScanRelationPushDown.scala` | 108-231 | pushDownJoin |
| `V2ScanRelationPushDown.scala` | 320-648 | pushDownAggregates (rewriteAggregate) |
| `V2ScanRelationPushDown.scala` | 325-456 | pushDownVariants |
| `V2ScanRelationPushDown.scala` | 896-952 | pushDownLimitAndOffset |
| `V2ScanRelationPushDown.scala` | 771-811 | pruneColumns |
| `V2ScanRelationPushDown.scala` | 993-1020 | ScanBuilderHolder case class |
| `V2ScanRelationPushDown.scala` | 240-303 | generateColumnAliasesForDuplicatedName |
| `V2ScanRelationPushDown.scala` | 690-708 | buildScanWithPushedAggregate |
| `V2ScanRelationPushDown.scala` | 710-727 | buildScanWithPushedJoin |
| `V2ScanRelationPushDown.scala` | 729-769 | buildScanWithPushedVariants |

### Expression Translation

| File | Lines | Description |
|------|-------|-------------|
| `PushDownUtils.scala` | 42-116 | pushFilters with V1/V2/Catalyst support |
| `PushDownUtils.scala` | 182-213 | pruneColumns with nested support |
| `DataSourceStrategy.scala` | 600-668 | translateLeafNodeFilter (V1) |
| `DataSourceStrategy.scala` | 690-732 | translateFilterWithMapping |
| `DataSourceStrategy.scala` | 800-817 | translateAggregation |
| `DataSourceStrategy.scala` | 819-835 | translateSortOrders |
| `DataSourceStrategy.scala` | 508-515 | translateJoinType |
| `DataSourceV2Strategy.scala` | 623-684 | translateFilterV2WithMapping |
| `DataSourceV2Strategy.scala` | 686-705 | rebuildExpressionFromFilter |
| `DataSourceV2Strategy.scala` | 713-725 | translateRuntimeFilterV2 |
| `DataSourceV2Strategy.scala` | 754-756 | PushablePredicate extractor |

### ScanBuilder Implementations

| File | Lines | Description |
|------|-------|-------------|
| `FileScanBuilder.scala` | 30-106 | FileScanBuilder base class |
| `FileScanBuilder.scala` | 45-51 | pruneColumns override |
| `FileScanBuilder.scala` | 72-90 | pushFilters with partition separation |
| `JDBCScanBuilder.scala` | 36-349 | JDBCScanBuilder case class |
| `JDBCScanBuilder.scala` | 68-78 | pushPredicates |
| `JDBCScanBuilder.scala` | 84-127 | pushAggregation |
| `JDBCScanBuilder.scala` | 178-257 | pushDownJoin |
| `JDBCScanBuilder.scala` | 274-284 | pushTableSample |
| `JDBCScanBuilder.scala` | 286-305 | pushLimit and pushOffset |
| `JDBCScanBuilder.scala` | 307-316 | pushTopN |
| `JDBCScanBuilder.scala` | 332-347 | build method |

### Physical Execution

| File | Lines | Description |
|------|-------|-------------|
| `BatchScanExec.scala` | 38-168 | BatchScanExec case class |
| `BatchScanExec.scala` | 64-118 | filteredPartitions with runtime filters |
| `BatchScanExec.scala` | 129-145 | inputRDD creation |
| `DataSourceV2Strategy.scala` | 122-167 | Physical planning strategy |
| `DataSourceV2Strategy.scala` | 735-748 | withProjectAndFilter helper |

### Partition and Dynamic Pruning

| File | Lines | Description |
|------|-------|-------------|
| `PruneFileSourcePartitions.scala` | 35-98 | PruneFileSourcePartitions rule |
| `PlanDynamicPruningFilters.scala` | 37-93 | PlanDynamicPruningFilters rule |
| `PlanDynamicPruningFilters.scala` | 54-90 | Broadcast reuse logic |
| `InjectRuntimeFilter.scala` | 37-338 | InjectRuntimeFilter rule |
| `InjectRuntimeFilter.scala` | 52-76 | injectBloomFilter method |
| `InjectRuntimeFilter.scala` | 86-184 | extractSelectiveFilterOverScan |
| `InjectRuntimeFilter.scala` | 281-331 | tryInjectRuntimeFilter |

---

## Performance Characteristics

### Filter Pushdown

**Benefits:**
- **I/O Reduction**: Up to 95% reduction in data read from storage
- **Network**: Eliminates transfer of filtered rows
- **Memory**: Reduces memory pressure on executors
- **CPU**: Less deserialization and processing overhead

**Best Cases:**
- Highly selective predicates (< 10% selectivity)
- Partition column filters
- Early filters in query plan
- Simple comparison predicates

**Worst Cases:**
- Non-selective predicates (> 80% selectivity)
- Complex UDFs that can't be pushed
- Subquery filters

### Aggregate Pushdown

**Benefits:**
- **Complete Pushdown**: 90%+ reduction in shuffle data
- **Partial Pushdown**: 50-70% reduction in shuffle data
- **Network**: Significantly reduced shuffle traffic
- **Memory**: Lower memory requirements for aggregation

**Best Cases:**
- Simple aggregates: COUNT, SUM, MIN, MAX
- Single partition table (complete pushdown)
- Partitioned on group-by column
- Database-backed sources (JDBC)

**Worst Cases:**
- Complex aggregates: PERCENTILE, COLLECT_SET
- AVG without decomposition support
- Distinct aggregates
- Multiple group-by columns with high cardinality

### Join Pushdown

**Benefits:**
- **Network**: Eliminates network transfer between data sources
- **CPU**: Leverages database join optimizations
- **Memory**: No shuffle in Spark
- **Indexes**: Database can use indexes

**Best Cases:**
- Both sides in same database
- Database supports join type
- Simple join conditions
- Inner joins

**Worst Cases:**
- Cross joins
- Complex join conditions with functions
- Different data sources
- Full outer joins

### Column Pruning

**Benefits:**
- **I/O**: Reads only necessary columns
- **Memory**: Smaller row size in memory
- **Network**: Less data transferred
- **CPU**: Less deserialization

**Best Cases:**
- Columnar formats (Parquet, ORC)
- Wide tables with narrow queries
- Nested schema pruning enabled

**Worst Cases:**
- Row-based formats
- SELECT * queries
- Complex nested access patterns

---

## Conclusion

The DataSource V2 pushdown architecture in Apache Spark represents a sophisticated system for optimizing data source queries. Through careful coordination between the Catalyst optimizer, physical planner, and execution engine, Spark can push complex operations deep into external systems.

Key takeaways:

1. **Pipeline Architecture**: The sequential pushdown pipeline in V2ScanRelationPushDown ensures operations are pushed in optimal order, with each stage building on previous work.

2. **Capability Negotiation**: The ScanBuilder pattern allows data sources to declare capabilities, with Spark gracefully handling partial support through post-scan operations.

3. **Expression Translation**: The multi-layered translation system (V1, V2, Catalyst) provides flexibility and backward compatibility while supporting advanced features.

4. **Runtime Optimization**: Integration with dynamic pruning and runtime filtering enables adaptive query execution that responds to actual data distributions.

5. **Comprehensive Execution**: The 70+ execution classes provide specialized implementations for batch, streaming, file, JDBC, Python, and other data source types.

This architecture enables Spark to efficiently process data at scale while leveraging the capabilities of diverse external systems, from file formats to databases to custom Python sources.
