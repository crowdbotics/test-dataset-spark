# Apache Spark Whole-Stage Code Generation System Analysis

## Executive Summary

Apache Spark's whole-stage code generation (WSCG) system is a sophisticated just-in-time (JIT) compilation framework that transforms query execution trees into optimized Java bytecode at runtime, significantly improving query performance by eliminating virtual function calls and enabling CPU-level optimizations. This analysis examines the intricate architecture spanning approximately 161 expression files and multiple code generation subsystems.

### Core Architecture

The whole-stage codegen system operates on a producer-consumer model coordinated through the `CodegenSupport` trait. Physical operators implementing this trait participate in a unified code generation pipeline that collapses multiple operators into a single compiled function. The system generates a `BufferedRowIterator` subclass containing a `processNext()` method that processes rows through the entire pipeline in a single function call, eliminating iterator overhead and enabling better CPU cache utilization.

**Key Components:**

1. **CodegenSupport Trait** (`WholeStageCodegenExec.scala:47-422`): Defines the produce/consume protocol where parent operators call `produce()` on children to generate input processing code, and children call `consume()` on parents to generate output handling code.

2. **WholeStageCodegenExec** (`WholeStageCodegenExec.scala:635-863`): The root operator that triggers compilation, manages the code generation context, handles fallback to interpreted execution when compilation fails or generated code exceeds JVM limits, and wraps child operators in the generated pipeline.

3. **CodegenContext** (`CodeGenerator.scala:136-1327`): Tracks mutable states, manages variable naming, implements subexpression elimination, splits large methods to avoid JVM limits, and coordinates nested class generation.

4. **CodeGenerator Object** (`CodeGenerator.scala:1435-1649`): Integrates with Janino compiler, manages a non-fate-sharing cache of compiled classes, tracks bytecode statistics, and handles compilation failures.

### The Produce-Consume Protocol

The protocol follows a recursive pattern where `produce()` generates code to iterate over input data, and `consume()` generates code to process each row:

```
WholeStageCodegen.doCodeGen()
  -> child.produce(ctx, this)
    -> operator.doProduce(ctx)
      -> childOperator.produce(ctx, operator)
        -> childOperator.doProduce(ctx)
          [generates input loop]
          -> operator.consume(ctx, outputVars)
            -> operator.doConsume(ctx, input, row)
              -> parent.consume(ctx, resultVars)
```

For example, `ProjectExec.doConsume()` (`basicPhysicalOperators.scala:68-91`) evaluates projection expressions with subexpression elimination, then calls `consume(ctx, resultVars)` to pass results to its parent. `FilterExec.doConsume()` (`basicPhysicalOperators.scala:249-270`) generates predicate evaluation code with short-circuit evaluation, increments metrics only for passing rows, then calls parent's consume.

### Subexpression Elimination

The system implements sophisticated common subexpression elimination (CSE) through `CodegenContext.subexpressionEliminationForWholeStageCodegen()` (`CodeGenerator.scala:1144-1258`). The algorithm:

1. Traverses expression trees building an `EquivalentExpressions` map
2. Identifies expressions appearing multiple times
3. Generates code for each common subexpression once
4. When total code size exceeds `methodSplitThreshold` (default 8KB), extracts each subexpression into a separate function
5. Validates parameter counts don't exceed JVM's 255 parameter limit
6. Stores results in mutable state variables accessible to all references

The non-split path keeps subexpression code inline, while the split path generates functions like:

```java
private void subExpr_0(int expr_0, boolean exprIsNull_0, ...) {
  // evaluation code
  subExprIsNull = isNull;
  subExprValue = value;
}
```

### Code Generation Subsystems

**GenerateUnsafeProjection** (`GenerateUnsafeProjection.scala:34-381`): Generates projections that produce `UnsafeRow` output by computing total row length, allocating buffer space via `UnsafeRowWriter`, writing fixed-length fields inline, and writing variable-length fields with offsets. Handles nested structures recursively and short-circuits when input is already `UnsafeRow`.

**GenerateMutableProjection** (`GenerateMutableProjection.scala:33-151`): Generates projections updating an existing `InternalRow` by evaluating expressions into mutable state variables, then calling `updateColumn()` to write values into the target row. Supports the `target()` method to reuse the projection with different output rows.

**GeneratePredicate** (`GeneratePredicate.scala:25-78`): Generates boolean predicates by creating a `BasePredicate` class with an `eval()` method that returns `!isNull && value`. Simpler than projections as it only needs to return a boolean result.

**GenerateOrdering** (`GenerateOrdering.scala:37-178`): Generates row comparators by generating comparison code for each sort column in order, handling null ordering (NullsFirst vs NullsLast), respecting ascending vs descending order, and short-circuiting when comparison yields non-zero result.

### Variable Scoping and Management

CodegenContext manages three variable categories:

1. **Inlined Mutable States** (`CodeGenerator.scala:190-191`): Primitive types and arrays declared as class fields when count < `OUTER_CLASS_VARIABLES_THRESHOLD` (10,000). Accessed directly by name.

2. **Compacted Array States** (`CodeGenerator.scala:200-246`): Non-primitive types stored in arrays of size `MUTABLESTATEARRAY_SIZE_LIMIT` (32,768). New arrays created when full. Accessed via `arrayName[index]`.

3. **References Array** (`CodeGenerator.scala:143-158`): Runtime objects (metrics, expressions, etc.) passed to generated class constructor. Accessed via `references[idx]`.

Variable naming uses a prefix system (`CodeGenerator.scala:585-604`): operators set `ctx.freshNamePrefix` (e.g., "bhj" for BroadcastHashJoin), then `freshName("var")` produces unique names like "bhj_var_0".

### Breaking Codegen Stages

`CollapseCodegenStages` (`WholeStageCodegenExec.scala:906-987`) determines stage boundaries based on:

1. **Operator Support**: Operator doesn't implement `CodegenSupport` or `supportCodegen` returns false
2. **Expression Limitations**: Contains `CodegenFallback` expressions (23 implementations found)
3. **Schema Complexity**: Output/input schema exceeds `wholeStageMaxNumFields` (calculated recursively for nested types)
4. **Join Operators**: `SortMergeJoinExec` and `ShuffledHashJoinExec` force children into separate stages
5. **Special Cases**: `LocalTableScanExec`, `EmptyRelationExec`, `CommandResultExec` never become stage roots to enable fast driver-local paths
6. **Columnar Output**: Operators with columnar output can't participate in row-based codegen

The algorithm uses depth-first post-order traversal to insert `WholeStageCodegenExec` nodes, wrapping non-codegen operators in `InputAdapter` to hide them from codegen subtrees.

### Fallback Mechanisms

The system implements multiple fallback layers:

**1. Compilation Failure** (`WholeStageCodegenExec.scala:732-742`):
```scala
try {
  CodeGenerator.compile(cleanedSource)
} catch {
  case NonFatal(_) if !Utils.isTesting && conf.codegenFallback =>
    logWarning("Whole-stage codegen disabled for plan")
    return child.execute()
}
```

**2. Bytecode Size Limits** (`WholeStageCodegenExec.scala:745-754`): If `maxMethodCodeSize` exceeds `hugeMethodLimit` (default 8000 bytes), codegen is disabled as JIT won't optimize methods larger than this threshold.

**3. Expression-Level Fallback** (`CodegenFallback.scala:26-58`): Expressions extending `CodegenFallback` generate code that calls their `eval()` method:
```scala
protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
  val idx = ctx.references.length
  ctx.references += this
  val objectTerm = ctx.addReferenceObj("obj", this)
  val code = code"""
    final InternalRow ${ev.value} =
      (InternalRow) $objectTerm.eval($input);
    final boolean ${ev.isNull} = ${ev.value} == null;
  """
  ev.copy(code = code)
}
```

### Janino Compiler Integration

CodeGenerator integrates with Janino (`CodeGenerator.scala:1502-1563`):

1. **ClassBodyEvaluator Setup**: Sets parent classloader to `ParentClassLoader` wrapper preventing `ClassNotFoundException` with causes. Sets class name to `org.apache.spark.sql.catalyst.expressions.GeneratedClass`. Configures default imports for common Spark types.

2. **Compilation**: Calls `evaluator.cook("generated.java", code.body)` to compile source to bytecode.

3. **Bytecode Analysis**: Extracts generated classes, analyzes method bytecode sizes, counts inner classes, measures constant pool size.

4. **Instantiation**: Returns `GeneratedClass` instance via reflection.

### Generated Code Caching

The system uses a `NonFateSharingCache` (`CodeGenerator.scala:1634-1648`) that:

- Keys on `(ClassLoaderRef, CodeAndComment)` pairs
- Prevents query cancellation during codegen from aborting other waiting queries
- Tracks compilation time and source code size metrics
- Size controlled by `codegenCacheMaxEntries` configuration
- Cache entries include both generated class and bytecode statistics

Generated code structure (`WholeStageCodegenExec.scala:680-711`):
```java
public Object generate(Object[] references) {
  return new GeneratedIteratorForCodegenStage1(references);
}

final class GeneratedIteratorForCodegenStage1 extends BufferedRowIterator {
  private Object[] references;
  private scala.collection.Iterator[] inputs;
  [mutable state declarations]

  public GeneratedIteratorForCodegenStage1(Object[] references) {
    this.references = references;
  }

  public void init(int index, scala.collection.Iterator[] inputs) {
    partitionIndex = index;
    this.inputs = inputs;
    [state initialization]
    [partition initialization]
  }

  protected void processNext() throws java.io.IOException {
    [generated pipeline code]
  }

  [added helper functions]
  [nested inner classes]
}
```

### Interaction with Expression Types

The system supports 100+ expression types through a protocol where each expression implements `doGenCode()` (`Expression.scala:280`). The framework:

1. Checks if expression is in `subExprEliminationExprs` map, reusing existing code if found
2. Calls `doGenCode(ctx, ev)` where `ev` contains fresh variable names
3. Reduces code size by extracting large expression code into functions
4. Adds expression toString as comment for debugging

Expression categories:

- **Leaf Expressions**: Generate code reading from input row or constants
- **Unary/Binary/Ternary**: Generate code evaluating children then applying operation
- **CodegenFallback**: Generate code calling interpreted eval()
- **Complex Expressions**: May generate multiple helper functions

The `ExprCode` structure captures three components:
- `code`: Block of statements to evaluate the expression
- `isNull`: Variable or literal representing null status
- `value`: Variable representing the result value

### Method Size Management

To avoid JVM's 64KB method limit, the system implements splitting strategies:

**1. Expression Splitting** (`CodeGenerator.scala:887-970`): `splitExpressions()` divides code into blocks of `methodSplitThreshold` bytes, generates a function for each block, returns function calls joined by `foldFunctions`.

**2. State Initialization Splitting** (`CodeGenerator.scala:390-398`): Splits `initMutableStates()` into multiple functions when initialization code is large.

**3. Consume Function Splitting** (`CodeGenerator.scala:196-234`): When `wholeStageSplitConsumeFuncByOperator` is enabled and parameters are valid, extracts `doConsume()` into a separate function.

**4. Inner Class Generation** (`CodeGenerator.scala:505-525`): When accumulated function code exceeds `GENERATED_CLASS_SIZE_THRESHOLD` (1MB), creates a new inner class to hold additional functions, avoiding constant pool limits (65,536 entries).

### Performance Characteristics

Whole-stage codegen provides:

- **Reduced Virtual Calls**: Single `processNext()` call vs. iterator chains
- **Better CPU Cache**: Tight loops processing columns sequentially
- **JIT Optimization**: Single large method JIT can optimize holistically
- **Reduced Overhead**: No boxing/unboxing, no polymorphic dispatch
- **Inlined Operations**: Expressions inlined directly into operator logic

Trade-offs:

- **Compilation Time**: Can be significant for complex queries with small data
- **Code Size Limits**: Must respect JVM bytecode and method size constraints
- **Memory Pressure**: Generated classes consume metaspace
- **Debugging Difficulty**: Generated code harder to debug than interpreted execution

The system tracks these metrics via `CodegenMetrics`: generated source code size, compilation time, generated class bytecode size, generated method bytecode size.

---

## Detailed Technical Analysis

### Section 1: CodegenSupport Trait and Produce/Consume Protocol

The `CodegenSupport` trait (`WholeStageCodegenExec.scala:47-422`) defines the core abstraction for operators participating in whole-stage codegen. Every operator implementing this trait must provide two critical methods:

**`doProduce(ctx: CodegenContext): String`** - Generates code to iterate over and produce input rows. This typically:
- Sets up loops over input data sources
- Calls child operators' `produce()` when not a leaf
- Calls `consume()` to pass rows to parent
- Manages state initialization for blocking operators

**`doConsume(ctx: CodegenContext, input: Seq[ExprCode], row: ExprCode): String`** - Generates code to process a single row from a child. This typically:
- Evaluates operator-specific logic (filters, projections, joins)
- Produces output variables
- Calls parent's `consume()` to pass processed results

The `produce()` method (`WholeStageCodegenExec.scala:94-101`) is the public interface that:
```scala
final def produce(ctx: CodegenContext, parent: CodegenSupport): String = {
  this.parent = parent
  ctx.freshNamePrefix = variablePrefix
  s"""
     |${ctx.registerComment(s"PRODUCE: ${this.simpleString(...)}")}
     |${doProduce(ctx)}
   """.stripMargin
}
```

Setting `this.parent = parent` establishes the parent-child relationship for the consume chain. Setting `ctx.freshNamePrefix` ensures variables generated by this operator have a consistent prefix for debugging.

The `consume()` method (`WholeStageCodegenExec.scala:153-207`) handles output variable preparation:
```scala
final def consume(ctx: CodegenContext, outputVars: Seq[ExprCode], row: String): String = {
  // Prepare input variables from either outputVars or row
  val inputVars = if (outputVars != null) {
    outputVars.map(_.copy())  // Copy to prevent mutation
  } else {
    // Extract columns from row
    output.zipWithIndex.map { case (attr, i) =>
      BoundReference(i, attr.dataType, attr.nullable).genCode(ctx)
    }
  }

  val rowVar = prepareRowVar(ctx, row, outputVars)

  // Update context for parent
  ctx.currentVars = inputVars
  ctx.INPUT_ROW = null
  ctx.freshNamePrefix = parent.variablePrefix

  // Evaluate only required variables
  val evaluated = evaluateRequiredVariables(output, inputVars, parent.usedInputs)

  // Optionally split consume into separate function
  val consumeFunc = if (shouldSplitConsume) {
    constructDoConsumeFunction(ctx, inputVars, row)
  } else {
    parent.doConsume(ctx, inputVars, rowVar)
  }

  s"""
     |${ctx.registerComment(s"CONSUME: ${parent.simpleString(...)}")}
     |$evaluated
     |$consumeFunc
   """.stripMargin
}
```

#### Variable Preparation Strategy

The `prepareRowVar()` method (`WholeStageCodegenExec.scala:123-146`) creates an `ExprCode` for the row:
- If `row` parameter is provided, wraps it as an `UnsafeRow` variable
- Otherwise, uses `GenerateUnsafeProjection.createCode()` to build an `UnsafeRow` from `outputVars`

This dual approach allows operators to work with either columnar (variables) or row-based representations.

#### Consumed Function Splitting

When enabled, `constructDoConsumeFunction()` (`WholeStageCodegenExec.scala:213-234`) extracts the parent's consume logic into a separate method:
```scala
private def constructDoConsumeFunction(...): String = {
  val (args, params, inputVarsInFunc) = constructConsumeParameters(...)
  val rowVar = prepareRowVar(ctx, row, inputVarsInFunc)

  val doConsume = ctx.freshName("doConsume")
  ctx.currentVars = inputVarsInFunc
  ctx.INPUT_ROW = null

  val doConsumeFuncName = ctx.addNewFunction(doConsume,
    s"""
       | private void $doConsume(${params.mkString(", ")}) throws java.io.IOException {
       |   ${parent.doConsume(ctx, inputVarsInFunc, rowVar)}
       | }
     """.stripMargin)

  s"$doConsumeFuncName(${args.mkString(", ")});"
}
```

This splitting occurs when:
1. `wholeStageSplitConsumeFuncByOperator` config is enabled
2. All output columns are materialized (no deferred evaluation)
3. Parameter count is valid (≤ 255 for JVM)

The benefit is preventing any single method from growing too large, improving JIT compilation.

#### Control Flow Features

**shouldStop() Check** (`WholeStageCodegenExec.scala:382-386`): Generated as `if (shouldStop()) return;` to support early termination. The `BufferedRowIterator.shouldStop()` returns true when `currentRows` is non-empty, allowing the pipeline to yield control after producing output.

**Limit Integration** (`WholeStageCodegenExec.scala:395-421`): The `limitNotReachedChecks` propagate limit conditions down to leaf nodes, allowing them to stop producing rows early:
```scala
def limitNotReachedCond: String = {
  if (parent.limitNotReachedChecks.isEmpty) ""
  else parent.limitNotReachedChecks.mkString("", " && ", " &&")
}
```

Leaf nodes use this in their loop condition: `while (limitNotReachedCond input.hasNext())`.

#### Blocking Operators

The `BlockingOperatorWithCodegen` trait (`WholeStageCodegenExec.scala:429-448`) modifies the protocol for operators that consume all input before producing output (sorts, aggregations):

```scala
trait BlockingOperatorWithCodegen extends CodegenSupport {
  override def needCopyResult: Boolean = false
  override def needStopCheck: Boolean = false
  override def limitNotReachedChecks: Seq[String] = Nil
  override protected def canCheckLimitNotReached: Boolean = true
}
```

These operators don't need stop checks (they always consume all input) and don't propagate limit checks to children (limits only apply after blocking).

### Section 2: CodegenContext and State Management

`CodegenContext` (`CodeGenerator.scala:136-1327`) is the central coordinator for code generation, managing:

#### Mutable State Tracking

Three categories of mutable state with different storage strategies:

**1. Inlined States** (`CodeGenerator.scala:190-191`):
```scala
private[catalyst] val inlinedMutableStates:
  mutable.ArrayBuffer[(String, String)] = mutable.ArrayBuffer.empty
```

Used when:
- `forceInline = true` (for original variable names)
- Type is primitive and count < `OUTER_CLASS_VARIABLES_THRESHOLD` (10,000)
- Type is multi-dimensional array

Declared as: `private int count_0;`

**2. Compacted Arrays** (`CodeGenerator.scala:200-246`):
```scala
private[catalyst] val arrayCompactedMutableStates:
  mutable.Map[String, MutableStateArrays] = mutable.Map.empty
```

For non-primitive types, stored in arrays up to `MUTABLESTATEARRAY_SIZE_LIMIT` (32,768) elements:
```java
private UTF8String[] mutableStateArray_0 = new UTF8String[32768];
private UTF8String[] mutableStateArray_1 = new UTF8String[15000];
```

The `MutableStateArrays` class (`CodeGenerator.scala:215-246`) manages array creation and slot allocation:
```scala
class MutableStateArrays {
  val arrayNames = mutable.ListBuffer.empty[String]
  private var currentIndex = 0

  def getNextSlot(): String = {
    if (currentIndex < MUTABLESTATEARRAY_SIZE_LIMIT) {
      val res = s"${arrayNames.last}[$currentIndex]"
      currentIndex += 1
      res
    } else {
      createNewArray()
      currentIndex = 1
      s"${arrayNames.last}[0]"
    }
  }
}
```

**3. Immutable States** (`CodeGenerator.scala:253-254`):
```scala
private val immutableStates: mutable.Map[String, (String, String)] =
  mutable.Map.empty
```

Added via `addImmutableStateIfNotExists()` (`CodeGenerator.scala:329-344`) to ensure states are only declared once, preventing duplicate field declarations.

#### State Declaration and Initialization

`declareMutableStates()` (`CodeGenerator.scala:361-388`) generates field declarations:
```scala
def declareMutableStates(): String = {
  val inlinedStates = inlinedMutableStates.distinct.map {
    case (javaType, variableName) =>
      s"private $javaType $variableName;"
  }

  val arrayStates = arrayCompactedMutableStates.flatMap {
    case (javaType, mutableStateArrays) =>
      mutableStateArrays.arrayNames.zipWithIndex.map { case (arrayName, index) =>
        val length = if (index + 1 == numArrays) {
          mutableStateArrays.getCurrentIndex
        } else {
          MUTABLESTATEARRAY_SIZE_LIMIT
        }
        s"private $javaType[] $arrayName = new $javaType[$length];"
      }
  }

  (inlinedStates ++ arrayStates).mkString("\n")
}
```

`initMutableStates()` (`CodeGenerator.scala:390-398`) generates initialization code, splitting into multiple functions if needed:
```scala
def initMutableStates(): String = {
  val initCodes = mutableStateInitCode.distinct.map(_ + "\n")
  splitExpressions(
    expressions = initCodes.toSeq,
    funcName = "init",
    arguments = Nil)
}
```

#### Subexpression Elimination

The sophisticated CSE implementation has two paths:

**Non-Split Path** (`CodeGenerator.scala:1157-1177`): When total code size is small, generates inline code:
```scala
val nonSplitCode = {
  val allStates = mutable.ArrayBuffer.empty[SubExprEliminationState]
  commonExprs.map { expr =>
    withSubExprEliminationExprs(localSubExprEliminationExprsForNonSplit.toMap) {
      val eval = expr.genCode(this)
      val childrenSubExprs = collectChildSubExpressions(expr)
      val state = SubExprEliminationState(eval, childrenSubExprs.toSeq)
      localSubExprEliminationExprsForNonSplit.put(ExpressionEquals(expr), state)
      allStates += state
      Seq(eval)
    }
  }
  allStates.toSeq
}
```

**Split Path** (`CodeGenerator.scala:1189-1256`): When code is large, extracts each subexpression into a function:
```scala
commonExprs.zipWithIndex.foreach { case (expr, i) =>
  val eval = expr.genCode(this)
  val value = addMutableState(javaType(expr.dataType), "subExprValue")
  val isNull = addMutableState(JAVA_BOOLEAN, "subExprIsNull")

  val fnName = freshName("subExpr")
  val inputVars = inputVarsForAllFuncs(i)
  val argList = inputVars.map(v =>
    s"${CodeGenerator.typeName(v.javaType)} ${v.variableName}")

  val fn = s"""
    |private void $fnName(${argList.mkString(", ")}) {
    |  ${eval.code}
    |  $isNull = ${eval.isNull};
    |  $value = ${eval.value};
    |}
    """.stripMargin

  val code = code"${addNewFunction(fnName, fn)}($inputVariables);"
  val state = SubExprEliminationState(
    ExprCode(code, JavaCode.isNullGlobal(isNull),
             JavaCode.global(value, expr.dataType)),
    childrenSubExprs.toSeq)
  localSubExprEliminationExprs.put(ExpressionEquals(expr), state)
}
```

Splitting requires validating parameter counts (`CodeGenerator.scala:1190`):
```scala
if (inputVarsForAllFuncs.map(calculateParamLengthFromExprValues)
    .forall(isValidParamLength)) {
  // proceed with split
}
```

The `isValidParamLength()` checks against `MAX_JVM_METHOD_PARAMS_LENGTH` (255).

#### Function Management

The context maintains a hierarchy of classes for large codebases:

**Class Tracking** (`CodeGenerator.scala:445-470`):
```scala
private val classes: mutable.ListBuffer[(String, String)] =
  mutable.ListBuffer[(String, String)](outerClassName -> null)

private val classSize: mutable.Map[String, Int] =
  mutable.Map[String, Int](outerClassName -> 0)

private val classFunctions: mutable.Map[String, mutable.Map[String, String]] =
  mutable.Map(outerClassName -> mutable.Map.empty[String, String])
```

**Function Addition** (`CodeGenerator.scala:487-525`):
```scala
def addNewFunction(funcName: String, funcCode: String,
                   inlineToOuterClass: Boolean): String = {
  val (className, classInstance) =
    if (inlineToOuterClass) {
      outerClassName -> ""
    } else if (currClassSize() > GENERATED_CLASS_SIZE_THRESHOLD) {
      val className = freshName("NestedClass")
      val classInstance = freshName("nestedClassInstance")
      addClass(className, classInstance)
      className -> classInstance
    } else {
      currClass()
    }

  addNewFunctionToClass(funcName, funcCode, className)

  if (className == outerClassName) {
    NewFunctionSpec(funcName, None, None)
  } else {
    NewFunctionSpec(funcName, Some(className), Some(classInstance))
  }
}
```

When the outer class exceeds `GENERATED_CLASS_SIZE_THRESHOLD` (1MB), a new inner class is created to hold additional functions.

**Function Declaration** (`CodeGenerator.scala:539-559`):
```scala
def declareAddedFunctions(): String = {
  val inlinedFunctions = classFunctions(outerClassName).values

  val initNestedClasses = classes.filter(_._1 != outerClassName).map {
    case (className, classInstance) =>
      s"private $className $classInstance = new $className();"
  }

  val declareNestedClasses = classFunctions
    .filter { case (k, _) => k != outerClassName }
    .map { case (className, functions) =>
      s"""
         |private class $className {
         |  ${functions.values.mkString("\n")}
         |}
       """.stripMargin
    }

  (inlinedFunctions ++ initNestedClasses ++ declareNestedClasses).mkString("\n")
}
```

### Section 3: WholeStageCodegenExec and Stage Boundaries

`WholeStageCodegenExec` (`WholeStageCodegenExec.scala:635-863`) is the physical operator that triggers compilation and execution of a codegen stage.

#### Code Generation Process

The `doCodeGen()` method (`WholeStageCodegenExec.scala:665-722`) orchestrates compilation:

```scala
def doCodeGen(): (CodegenContext, CodeAndComment) = {
  val startTime = System.nanoTime()
  val ctx = new CodegenContext

  // Generate the main pipeline code
  val code = child.asInstanceOf[CodegenSupport].produce(ctx, this)

  // Wrap in processNext() method
  ctx.addNewFunction("processNext",
    s"""
      protected void processNext() throws java.io.IOException {
        ${code.trim}
      }
     """, inlineToOuterClass = true)

  val className = generatedClassName()

  val source = s"""
    public Object generate(Object[] references) {
      return new $className(references);
    }

    final class $className extends ${classOf[BufferedRowIterator].getName} {
      private Object[] references;
      private scala.collection.Iterator[] inputs;
      ${ctx.declareMutableStates()}

      public $className(Object[] references) {
        this.references = references;
      }

      public void init(int index, scala.collection.Iterator[] inputs) {
        partitionIndex = index;
        this.inputs = inputs;
        ${ctx.initMutableStates()}
        ${ctx.initPartition()}
      }

      ${ctx.emitExtraCode()}
      ${ctx.declareAddedFunctions()}
    }
    """.trim

  val cleanedSource = CodeFormatter.stripOverlappingComments(
    new CodeAndComment(CodeFormatter.stripExtraNewLines(source),
                       ctx.getPlaceHolderToComments()))

  val duration = System.nanoTime() - startTime
  WholeStageCodegenExec.increaseCodeGenTime(duration)

  (ctx, cleanedSource)
}
```

#### Execution with Fallback

The `doExecute()` method (`WholeStageCodegenExec.scala:730-792`) handles compilation and fallback:

```scala
override def doExecute(): RDD[InternalRow] = {
  val (ctx, cleanedSource) = doCodeGen()

  // Attempt compilation
  val (_, compiledCodeStats) = try {
    CodeGenerator.compile(cleanedSource)
  } catch {
    case NonFatal(_) if !Utils.isTesting && conf.codegenFallback =>
      logWarning(s"Whole-stage codegen disabled for plan (id=$codegenStageId)")
      return child.execute()
  }

  // Check bytecode size limits
  if (compiledCodeStats.maxMethodCodeSize > conf.hugeMethodLimit) {
    logInfo(s"Found too long generated codes, bytecode size " +
      s"${compiledCodeStats.maxMethodCodeSize} > limit ${conf.hugeMethodLimit}")
    return child.execute()
  }

  val references = ctx.references.toArray
  val durationMs = longMetric("pipelineTime")

  val rdds = child.asInstanceOf[CodegenSupport].inputRDDs()
  assert(rdds.size <= 2, "Up to two input RDDs can be supported")

  val cleanedSourceOpt = tryBroadcastCleanedSource(cleanedSource)
  val evaluatorFactory = new WholeStageCodegenEvaluatorFactory(
    cleanedSourceOpt, durationMs, references)

  if (rdds.length == 1) {
    rdds.head.mapPartitionsWithEvaluator(evaluatorFactory)
  } else {
    rdds.head.zipPartitionsWithEvaluator(rdds(1), evaluatorFactory)
  }
}
```

The fallback strategy:
1. Compilation failure → execute interpreted
2. Bytecode too large → execute interpreted
3. Otherwise → use compiled code

#### Source Code Broadcasting

For large generated code, `tryBroadcastCleanedSource()` (`WholeStageCodegenExec.scala:850-862`) broadcasts the source to avoid sending it with every task:

```scala
private[spark] def tryBroadcastCleanedSource(code: CodeAndComment):
    Either[broadcast.Broadcast[CodeAndComment], CodeAndComment] = {
  def exceedThreshold(): Boolean = {
    code.body.length + code.comment.iterator
      .map(e => e._1.length + e._2.length).sum >
      conf.broadcastCleanedSourceThreshold
  }

  val enabled = conf.broadcastCleanedSourceThreshold >= 0
  if (enabled && exceedThreshold()) {
    scala.util.Left(sparkContext.broadcast(code))
  } else {
    scala.util.Right(code)
  }
}
```

#### CollapseCodegenStages Rule

The `CollapseCodegenStages` rule (`WholeStageCodegenExec.scala:906-987`) determines stage boundaries:

```scala
case class CollapseCodegenStages(
    codegenStageCounter: AtomicInteger = new AtomicInteger(0))
  extends Rule[SparkPlan] {

  private def supportCodegen(plan: SparkPlan): Boolean = plan match {
    case plan: CodegenSupport if plan.supportCodegen =>
      val willFallback = plan.expressions.exists(
        _.exists(e => !supportCodegen(e)))
      val hasTooManyOutputFields =
        WholeStageCodegenExec.isTooManyFields(conf, plan.schema)
      val hasTooManyInputFields =
        plan.children.exists(p =>
          WholeStageCodegenExec.isTooManyFields(conf, p.schema))
      !willFallback && !hasTooManyOutputFields && !hasTooManyInputFields
    case _ => false
  }

  private def insertInputAdapter(plan: SparkPlan): SparkPlan = {
    plan match {
      case p if !supportCodegen(p) =>
        InputAdapter(insertWholeStageCodegen(p))
      case j: SortMergeJoinExec =>
        j.withNewChildren(j.children.map(
          child => InputAdapter(insertWholeStageCodegen(child))))
      case j: ShuffledHashJoinExec =>
        j.withNewChildren(j.children.map(
          child => InputAdapter(insertWholeStageCodegen(child))))
      case p => p.withNewChildren(p.children.map(insertInputAdapter))
    }
  }

  private def insertWholeStageCodegen(plan: SparkPlan): SparkPlan = {
    plan match {
      case plan if plan.output.length == 1 &&
                   plan.output.head.dataType.isInstanceOf[ObjectType] =>
        plan.withNewChildren(plan.children.map(insertWholeStageCodegen))
      case plan: LocalTableScanExec => plan
      case plan: EmptyRelationExec => plan
      case plan: CommandResultExec => plan
      case plan: CodegenSupport if supportCodegen(plan) =>
        assert(!plan.supportsColumnar)
        WholeStageCodegenExec(insertInputAdapter(plan))(
          codegenStageCounter.incrementAndGet())
      case other =>
        other.withNewChildren(other.children.map(insertWholeStageCodegen))
    }
  }

  def apply(plan: SparkPlan): SparkPlan = {
    if (conf.wholeStageEnabled &&
        conf.codegenFactoryMode != CodegenObjectFactoryMode.NO_CODEGEN) {
      insertWholeStageCodegen(plan)
    } else {
      plan
    }
  }
}
```

The `isTooManyFields()` method (`WholeStageCodegenExec.scala:574-584`) recursively counts nested fields:

```scala
private def numOfNestedFields(dataType: DataType): Int = dataType match {
  case dt: StructType => dt.fields.map(f => numOfNestedFields(f.dataType)).sum
  case m: MapType => numOfNestedFields(m.keyType) + numOfNestedFields(m.valueType)
  case a: ArrayType => numOfNestedFields(a.elementType)
  case u: UserDefinedType[_] => numOfNestedFields(u.sqlType)
  case _ => 1
}

def isTooManyFields(conf: SQLConf, dataType: DataType): Boolean = {
  numOfNestedFields(dataType) > conf.wholeStageMaxNumFields
}
```

### Section 4: Code Generator and Janino Integration

#### Compilation Pipeline

`CodeGenerator.compile()` (`CodeGenerator.scala:1488-1497`) provides the public compilation interface with caching:

```scala
def compile(code: CodeAndComment): (GeneratedClass, ByteCodeStats) = try {
  val classLoaderRef = new HashableWeakReference(Utils.getContextOrSparkClassLoader)
  cache.get((classLoaderRef, code))
} catch {
  case e @ (_: UncheckedExecutionException | _: ExecutionError) =>
    throw e.getCause
}
```

The cache (`CodeGenerator.scala:1634-1648`) is a `NonFateSharingCache`:

```scala
private val cache = {
  val loadFunc: ((HashableWeakReference, CodeAndComment)) =>
      (GeneratedClass, ByteCodeStats) = {
    case (_, code) =>
      val startTime = System.nanoTime()
      val result = doCompile(code)
      val endTime = System.nanoTime()
      val duration = endTime - startTime
      val timeMs: Double = duration.toDouble / NANOS_PER_MILLIS
      CodegenMetrics.METRIC_SOURCE_CODE_SIZE.update(code.body.length)
      CodegenMetrics.METRIC_COMPILATION_TIME.update(timeMs.toLong)
      logInfo(log"Code generated in ${MDC(TOTAL_TIME, timeMs)} ms")
      _compileTime.add(duration)
      result
  }
  NonFateSharingCache(loadFunc, SQLConf.get.codegenCacheMaxEntries)
}
```

The `NonFateSharingCache` ensures that if a query gets canceled during codegen, other queries waiting on the same code aren't wrongly aborted.

#### Janino Configuration

`doCompile()` (`CodeGenerator.scala:1502-1563`) sets up Janino:

```scala
private[this] def doCompile(code: CodeAndComment):
    (GeneratedClass, ByteCodeStats) = {
  val evaluator = new ClassBodyEvaluator()

  val parentClassLoader = new ParentClassLoader(
    Utils.getContextOrSparkClassLoader)
  evaluator.setParentClassLoader(parentClassLoader)

  evaluator.setClassName(
    "org.apache.spark.sql.catalyst.expressions.GeneratedClass")

  evaluator.setDefaultImports(
    classOf[Platform].getName,
    classOf[InternalRow].getName,
    classOf[UnsafeRow].getName,
    classOf[GeographyVal].getName,
    classOf[GeometryVal].getName,
    classOf[UTF8String].getName,
    classOf[Decimal].getName,
    classOf[CalendarInterval].getName,
    classOf[VariantVal].getName,
    classOf[ArrayData].getName,
    classOf[UnsafeArrayData].getName,
    classOf[MapData].getName,
    classOf[UnsafeMapData].getName,
    classOf[Expression].getName,
    classOf[TaskContext].getName,
    classOf[TaskKilledException].getName,
    classOf[InputMetrics].getName,
    classOf[CollationAwareUTF8String].getName,
    classOf[CollationFactory].getName,
    classOf[CollationSupport].getName,
    QueryExecutionErrors.getClass.getName.stripSuffix("$")
  )

  evaluator.setExtendedClass(classOf[GeneratedClass])

  logBasedOnLevel(SQLConf.get.codegenLogLevel) {
    evaluator.setDebuggingInformation(true, true, false)
    log"\n${MDC(LogKeys.CODE, CodeFormatter.format(code))}"
  }

  val codeStats = try {
    evaluator.cook("generated.java", code.body)
    updateAndGetCompilationStats(evaluator)
  } catch {
    case e: InternalCompilerException =>
      logError("Failed to compile the generated Java code.", e)
      logGeneratedCode(code)
      throw QueryExecutionErrors.internalCompilerError(e)
    case e: CompileException =>
      logError("Failed to compile the generated Java code.", e)
      logGeneratedCode(code)
      throw QueryExecutionErrors.compilerError(e)
  }

  (evaluator.getClazz().getConstructor().newInstance()
    .asInstanceOf[GeneratedClass], codeStats)
}
```

The `ParentClassLoader` wrapper (`CodeGenerator.scala:1505-1513`) is crucial:
> This classloader does not throw a ClassNotFoundException with a cause set (i.e. exception.getCause returns a null). This classloader is needed because janino will throw the exception directly if the parent classloader throws a ClassNotFoundException with cause set instead of trying to find other possible classes.

#### Bytecode Analysis

`updateAndGetCompilationStats()` (`CodeGenerator.scala:1579-1619`) analyzes generated bytecode:

```scala
private def updateAndGetCompilationStats(
    evaluator: ClassBodyEvaluator): ByteCodeStats = {
  val classes = evaluator.getBytecodes.asScala

  val codeStats = classes.map { case (_, classBytes) =>
    val classCodeSize = classBytes.length
    CodegenMetrics.METRIC_GENERATED_CLASS_BYTECODE_SIZE.update(classCodeSize)

    try {
      val cf = new ClassFile(new ByteArrayInputStream(classBytes))
      val constPoolSize = cf.getConstantPoolSize
      val methodCodeSizes = cf.methodInfos.asScala.flatMap { method =>
        method.getAttributes.collect { case attr: CodeAttribute =>
          val byteCodeSize = attr.code.length
          CodegenMetrics.METRIC_GENERATED_METHOD_BYTECODE_SIZE.update(byteCodeSize)

          if (byteCodeSize > DEFAULT_JVM_HUGE_METHOD_LIMIT) {
            logInfo(log"Generated method too long to be JIT compiled: " +
              log"${MDC(CLASS_NAME, cf.getThisClassName)}." +
              log"${MDC(METHOD_NAME, method.getName)} is " +
              log"${MDC(BYTECODE_SIZE, byteCodeSize)} bytes")
          }

          byteCodeSize
        }
      }
      (methodCodeSizes.max, constPoolSize)
    } catch {
      case NonFatal(e) =>
        logWarning("Error calculating stats of compiled class.", e)
        (-1, -1)
    }
  }

  val (maxMethodSizes, constPoolSize) = codeStats.unzip
  ByteCodeStats(
    maxMethodCodeSize = maxMethodSizes.max,
    maxConstPoolSize = constPoolSize.max,
    numInnerClasses = classes.size - 2)
}
```

The `DEFAULT_JVM_HUGE_METHOD_LIMIT` (`CodeGenerator.scala:1439`) is 8000 bytes, matching the OpenJDK HotSpot JVM's default threshold for JIT compilation.

### Section 5: Expression System Integration

#### Expression Code Generation Protocol

Every expression implements `genCode()` (`Expression.scala:216-238`):

```scala
def genCode(ctx: CodegenContext): ExprCode = {
  ctx.subExprEliminationExprs.get(ExpressionEquals(this)).map { subExprState =>
    // Reuse subexpression
    ExprCode(
      ctx.registerComment(this.toString),
      subExprState.eval.isNull,
      subExprState.eval.value)
  }.getOrElse {
    val isNull = ctx.freshName("isNull")
    val value = ctx.freshName("value")
    val eval = doGenCode(ctx, ExprCode(
      JavaCode.isNullVariable(isNull),
      JavaCode.variable(value, dataType)))
    reduceCodeSize(ctx, eval)
    if (eval.code.toString.nonEmpty) {
      eval.copy(code = ctx.registerComment(this.toString) + eval.code)
    } else {
      eval
    }
  }
}
```

The `reduceCodeSize()` method (`Expression.scala:240-269`) extracts large expression code into functions:

```scala
private def reduceCodeSize(ctx: CodegenContext, eval: ExprCode): Unit = {
  val splitThreshold = SQLConf.get.methodSplitThreshold
  if (eval.code.length > splitThreshold &&
      ctx.INPUT_ROW != null && ctx.currentVars == null) {
    val setIsNull = if (!eval.isNull.isInstanceOf[LiteralValue]) {
      val globalIsNull = ctx.addMutableState(CodeGenerator.JAVA_BOOLEAN,
                                              "globalIsNull")
      val localIsNull = eval.isNull
      eval.isNull = JavaCode.isNullGlobal(globalIsNull)
      s"$globalIsNull = $localIsNull;"
    } else {
      ""
    }

    val javaType = CodeGenerator.javaType(dataType)
    val newValue = ctx.freshName("value")

    val funcName = ctx.freshName(nodeName)
    val funcFullName = ctx.addNewFunction(funcName,
      s"""
         |private $javaType $funcName(InternalRow ${ctx.INPUT_ROW}) {
         |  ${eval.code}
         |  $setIsNull
         |  return ${eval.value};
         |}
       """.stripMargin)

    eval.value = JavaCode.variable(newValue, dataType)
    eval.code = code"$javaType $newValue = $funcFullName(${ctx.INPUT_ROW});"
  }
}
```

#### CodegenFallback Trait

For expressions not implementing custom codegen, `CodegenFallback` (`codegen/CodegenFallback.scala:26-58`) generates interpreted calls:

```scala
trait CodegenFallback extends Expression {
  protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val input = if (this.isInstanceOf[LeafExpression]) "null" else ctx.INPUT_ROW
    val idx = ctx.references.length
    ctx.references += this
    var childIndex = idx

    // Add nondeterministic children to references
    this.foreach {
      case n: Nondeterministic =>
        ctx.references += n
        childIndex += 1
        ctx.addPartitionInitializationStatement(
          s"""((Nondeterministic) references[$childIndex])
             |  .initialize(partitionIndex);""".stripMargin)
      case _ =>
    }

    val objectTerm = ctx.addReferenceObj("obj", this,
                                         this.getClass.getName)

    val code = code"""
      final InternalRow ${ev.value} =
        (InternalRow)$objectTerm.eval($input);
      final boolean ${ev.isNull} = ${ev.value} == null;
    """
    ev.copy(code = code)
  }
}
```

The system found 23 expressions using `CodegenFallback`, typically complex operations like:
- XML/JSON parsing expressions
- Regex operations with complex patterns
- Certain mathematical functions
- User-defined functions without codegen

#### Example: BinaryExpression Codegen

A typical binary expression like `Add` generates code like:

```java
// Generate left child
boolean isNull_0 = false;
int value_0 = i.getInt(0);

// Generate right child
boolean isNull_1 = false;
int value_1 = i.getInt(1);

// Combine results
boolean isNull_2 = isNull_0 || isNull_1;
int value_2 = -1;
if (!isNull_2) {
  value_2 = value_0 + value_1;
}
```

The null handling follows SQL semantics where any null input produces null output.

### Section 6: Detailed Operator Examples

#### ProjectExec Code Generation

`ProjectExec.doConsume()` (`basicPhysicalOperators.scala:68-91`) demonstrates the codegen pattern:

```scala
override def doConsume(ctx: CodegenContext, input: Seq[ExprCode],
                       row: ExprCode): String = {
  val exprs = bindReferences[Expression](projectList, child.output)

  val (subExprsCode, resultVars, localValInputs) =
    if (conf.subexpressionEliminationEnabled) {
      val subExprs = ctx.subexpressionEliminationForWholeStageCodegen(exprs)
      val genVars = ctx.withSubExprEliminationExprs(subExprs.states) {
        exprs.map(_.genCode(ctx))
      }
      (ctx.evaluateSubExprEliminationState(subExprs.states.values),
       genVars,
       subExprs.exprCodesNeedEvaluate)
    } else {
      ("", exprs.map(_.genCode(ctx)), Seq.empty)
    }

  val nonDeterministicAttrs = projectList.filterNot(_.deterministic)
    .map(_.toAttribute)

  s"""
     |// common sub-expressions
     |${evaluateVariables(localValInputs)}
     |$subExprsCode
     |${evaluateRequiredVariables(output, resultVars,
     |                            AttributeSet(nonDeterministicAttrs))}
     |${consume(ctx, resultVars)}
   """.stripMargin
}
```

Generated code structure:
```java
// Evaluate any input variables needed by subexpressions
int inputVar_0 = ...;

// Evaluate subexpressions
subExpr_0(inputVar_0);

// Evaluate non-deterministic expressions
boolean isNull_1 = ...;
UTF8String value_1 = ...;

// Call parent's consume
[parent consume code]
```

#### FilterExec Code Generation

`FilterExec.doConsume()` (`basicPhysicalOperators.scala:249-270`) generates predicate evaluation with short-circuiting:

```scala
override def doConsume(ctx: CodegenContext, input: Seq[ExprCode],
                       row: ExprCode): String = {
  val numOutput = metricTerm(ctx, "numOutputRows")

  val predicateCode = generatePredicateCode(
    ctx, child.output, input, output,
    notNullPreds, otherPreds, notNullAttributes)

  val resultVars = input.zipWithIndex.map { case (ev, i) =>
    if (notNullAttributes.contains(child.output(i).exprId)) {
      ev.isNull = FalseLiteral
    }
    ev
  }

  s"""
     |do {
     |  $predicateCode
     |  $numOutput.add(1);
     |  ${consume(ctx, resultVars)}
     |} while (false);
   """.stripMargin
}
```

The `generatePredicateCode()` method (`basicPhysicalOperators.scala:143-216`) produces:

```java
do {
  // IsNotNull checks first
  if (input[i].isNullAt(0)) continue;

  // Other predicates with null checks
  boolean isNull_0 = input[i].isNullAt(1);
  int value_0 = isNull_0 ? -1 : input[i].getInt(1);
  if (!(!isNull_0 && value_0 > 10)) continue;

  // More predicates...

  // Remaining IsNotNull checks
  if (input[i].isNullAt(5)) continue;

  numOutputRows.add(1);
  [parent consume code]
} while (false);
```

The `do { } while (false)` wrapper allows `continue` statements to break out of predicate evaluation.

#### HashAggregateExec Code Generation

Hash aggregation (`aggregate/HashAggregateExec.scala`) demonstrates blocking operator codegen. The `doProduce()` generates:

```java
// Initialize hash map
if (!agg_initAgg) {
  agg_initAgg = true;

  // Create hash map
  agg_hashMap = new UnsafeFixedWidthAggregationMap(...);

  // Process input
  [child.produce() code]

  // Finalize aggregates
  agg_mapIter = agg_hashMap.iterator();
}

// Output results
while (agg_mapIter.next()) {
  UnsafeRow agg_aggKey = (UnsafeRow) agg_mapIter.getKey();
  UnsafeRow agg_aggBuffer = (UnsafeRow) agg_mapIter.getValue();

  // Extract key columns
  boolean agg_isNull_0 = agg_aggKey.isNullAt(0);
  int agg_value_0 = agg_isNull_0 ? -1 : agg_aggKey.getInt(0);

  // Extract aggregate results
  boolean agg_isNull_1 = agg_aggBuffer.isNullAt(0);
  long agg_value_1 = agg_isNull_1 ? -1L : agg_aggBuffer.getLong(0);

  // Call parent consume
  [parent consume code]

  if (shouldStop()) return;
}
```

The `doConsume()` generates hash map update code:

```java
// Create aggregation buffer entry
UnsafeRow agg_unsafeRowAggBuffer = null;
UnsafeRow agg_result = null;

// Try to find existing entry
agg_unsafeRowAggBuffer = agg_hashMap.getAggregationBufferFromUnsafeRow(
  agg_keyTerm);

if (agg_unsafeRowAggBuffer == null) {
  // New group - create buffer
  agg_unsafeRowAggBuffer = agg_hashMap.getAggregationBufferFromUnsafeRow(
    agg_keyTerm);
  // Initialize aggregates
  agg_unsafeRowAggBuffer.setLong(0, 0L);
}

// Update aggregates
long agg_value = agg_unsafeRowAggBuffer.getLong(0);
agg_unsafeRowAggBuffer.setLong(0, agg_value + 1L);
```

---

## Code References

### Core Files

1. **WholeStageCodegenExec.scala** (`/sql/core/src/main/scala/org/apache/spark/sql/execution/WholeStageCodegenExec.scala`)
   - Lines 47-422: `CodegenSupport` trait definition
   - Lines 94-101: `produce()` method
   - Lines 153-207: `consume()` method
   - Lines 213-234: `constructDoConsumeFunction()`
   - Lines 429-448: `BlockingOperatorWithCodegen` trait
   - Lines 635-863: `WholeStageCodegenExec` case class
   - Lines 665-722: `doCodeGen()` method
   - Lines 730-792: `doExecute()` with fallback
   - Lines 906-987: `CollapseCodegenStages` rule

2. **CodeGenerator.scala** (`/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/CodeGenerator.scala`)
   - Lines 136-1327: `CodegenContext` class
   - Lines 190-191: Inlined mutable states
   - Lines 200-246: Compacted array states
   - Lines 287-312: `addMutableState()` method
   - Lines 361-388: `declareMutableStates()` method
   - Lines 415-435: Equivalent expressions tracking
   - Lines 487-525: `addNewFunction()` method
   - Lines 539-559: `declareAddedFunctions()` method
   - Lines 887-970: `splitExpressions()` method
   - Lines 1144-1258: `subexpressionEliminationForWholeStageCodegen()`
   - Lines 1265-1310: `subexpressionElimination()` method
   - Lines 1435-1649: `CodeGenerator` object
   - Lines 1488-1497: `compile()` method
   - Lines 1502-1563: `doCompile()` method with Janino
   - Lines 1579-1619: `updateAndGetCompilationStats()`
   - Lines 1634-1648: Compilation cache

3. **Expression.scala** (`/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Expression.scala`)
   - Lines 91-299: `Expression` abstract class
   - Lines 216-238: `genCode()` method
   - Lines 240-269: `reduceCodeSize()` method
   - Lines 280: `doGenCode()` abstract method

4. **GenerateUnsafeProjection.scala** (`/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/GenerateUnsafeProjection.scala`)
   - Lines 34-381: Complete object definition
   - Lines 49-82: `writeStructToBuffer()` method
   - Lines 84-150: `writeExpressionsToBuffer()` method
   - Lines 152-204: `writeArrayToBuffer()` method
   - Lines 206-253: `writeMapToBuffer()` method
   - Lines 286-316: `createCode()` method
   - Lines 334-380: `create()` compilation method

5. **GenerateMutableProjection.scala** (`/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/GenerateMutableProjection.scala`)
   - Lines 33-151: Complete object definition
   - Lines 56-150: `create()` method

6. **GeneratePredicate.scala** (`/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/GeneratePredicate.scala`)
   - Lines 25-78: Complete object definition
   - Lines 37-77: `create()` method

7. **GenerateOrdering.scala** (`/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/GenerateOrdering.scala`)
   - Lines 37-178: Complete object definition
   - Lines 58-63: `genComparisons()` for StructType
   - Lines 83-143: `genComparisons()` main method
   - Lines 145-177: `create()` method

8. **CodegenFallback.scala** (`/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/CodegenFallback.scala`)
   - Lines 26-58: Complete trait definition
   - Lines 28-56: `doGenCode()` fallback implementation

9. **BufferedRowIterator.java** (`/sql/core/src/main/java/org/apache/spark/sql/execution/BufferedRowIterator.java`)
   - Lines 33-98: Complete class definition
   - Lines 41-46: `hasNext()` method
   - Lines 48-50: `next()` method
   - Lines 72-74: `append()` method
   - Lines 81-83: `shouldStop()` method
   - Lines 97: `processNext()` abstract method

10. **basicPhysicalOperators.scala** (`/sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala`)
    - Lines 42-92: `ProjectExec` case class
    - Lines 54-56: `doProduce()` method
    - Lines 68-91: `doConsume()` method
    - Lines 220-270: `FilterExec` case class
    - Lines 245-247: `doProduce()` method
    - Lines 249-270: `doConsume()` method
    - Lines 143-216: `generatePredicateCode()` helper

### Configuration Constants

- `OUTER_CLASS_VARIABLES_THRESHOLD` = 10,000 (line 1459)
- `MUTABLESTATEARRAY_SIZE_LIMIT` = 32,768 (line 1464)
- `GENERATED_CLASS_SIZE_THRESHOLD` = 1,000,000 bytes (line 1455)
- `MAX_JVM_METHOD_PARAMS_LENGTH` = 255 (line 1442)
- `DEFAULT_JVM_HUGE_METHOD_LIMIT` = 8,000 bytes (line 1439)
- `methodSplitThreshold` = configurable, default 8KB
- `wholeStageMaxNumFields` = configurable
- `hugeMethodLimit` = configurable, default 8000 bytes
- `codegenCacheMaxEntries` = configurable
- `broadcastCleanedSourceThreshold` = configurable

---

## Architecture Diagrams

### Whole-Stage Codegen Pipeline

```mermaid
graph TD
    A[Query Plan] -->|CollapseCodegenStages| B[Insert WholeStageCodegenExec]
    B --> C[doCodeGen]
    C --> D[Create CodegenContext]
    D --> E[child.produce]
    E --> F[Recursive produce/consume]
    F --> G[Generate Java Source]
    G --> H{Compile with Janino}
    H -->|Success| I[Check Bytecode Size]
    H -->|Failure| J[Fallback: child.execute]
    I -->|Size OK| K[Create BufferedRowIterator]
    I -->|Too Large| J
    K --> L[mapPartitions with Evaluator]
    L --> M[Execute Generated Code]
    J --> N[Execute Interpreted]
```

### Produce-Consume Protocol Flow

```mermaid
sequenceDiagram
    participant WSC as WholeStageCodegenExec
    participant Filter as FilterExec
    participant Project as ProjectExec
    participant Scan as InputAdapter

    WSC->>Filter: produce(ctx, WSC)
    Filter->>Filter: doProduce(ctx)
    Filter->>Project: produce(ctx, Filter)
    Project->>Project: doProduce(ctx)
    Project->>Scan: produce(ctx, Project)
    Scan->>Scan: doProduce(ctx)
    Note over Scan: Generate input loop
    Scan->>Project: consume(ctx, outputVars)
    Project->>Project: doConsume(ctx, input, row)
    Note over Project: Evaluate projections
    Project->>Filter: consume(ctx, resultVars)
    Filter->>Filter: doConsume(ctx, input, row)
    Note over Filter: Evaluate predicates
    Filter->>WSC: consume(ctx, resultVars)
    WSC->>WSC: doConsume(ctx, input, row)
    Note over WSC: append(row)
```

### Subexpression Elimination Process

```mermaid
graph TD
    A[Input Expressions] --> B[EquivalentExpressions.addExprTree]
    B --> C[getCommonSubexpressions]
    C --> D{Check Code Size}
    D -->|Small| E[Non-Split Path]
    D -->|Large| F{Valid Param Length?}
    F -->|Yes| G[Split Path]
    F -->|No| E
    E --> H[Inline Subexpression Code]
    H --> I[Store in subExprEliminationExprs Map]
    G --> J[Generate Subexpression Function]
    J --> K[Add Mutable State Variables]
    K --> L[Generate Function Call Code]
    L --> I
    I --> M[Reuse in Expression.genCode]
```

### CodegenContext State Management

```mermaid
graph TD
    A[addMutableState] --> B{Check Type & Conditions}
    B -->|forceInline=true| C[Inlined States]
    B -->|Primitive & count<10000| C
    B -->|Multi-dim Array| C
    B -->|Otherwise| D[Compacted Arrays]
    C --> E[private int var_0]
    D --> F{Current Array Full?}
    F -->|No| G[arrayName[index]]
    F -->|Yes| H[Create New Array]
    H --> G
    E --> I[declareMutableStates]
    G --> I
    I --> J[Generated Class Fields]
    C --> K[mutableStateInitCode]
    D --> K
    K --> L[initMutableStates]
    L --> M[Split if Needed]
    M --> N[init/init_0/init_1 functions]
```

### Code Generation Class Structure

```mermaid
classDiagram
    class GeneratedClass {
        +generate(references: Object[]): Object
    }

    class BufferedRowIterator {
        #LinkedList~InternalRow~ currentRows
        #UnsafeRow unsafeRow
        #int partitionIndex
        +hasNext(): boolean
        +next(): InternalRow
        +append(row: InternalRow)
        +shouldStop(): boolean
        +processNext(): void*
    }

    class GeneratedIteratorForCodegenStageN {
        -Object[] references
        -Iterator[] inputs
        -int mutableStateArray_0[]
        -UTF8String value_0
        +init(index: int, inputs: Iterator[])
        #processNext()
        -subExpr_0(params)
        -NestedClass nestedClassInstance
    }

    class NestedClass {
        -helperFunction_0()
        -helperFunction_1()
    }

    GeneratedClass <|-- BufferedRowIterator
    BufferedRowIterator <|-- GeneratedIteratorForCodegenStageN
    GeneratedIteratorForCodegenStageN *-- NestedClass
```

### Expression Code Generation Flow

```mermaid
graph TD
    A[Expression.genCode] --> B{In subExprEliminationExprs?}
    B -->|Yes| C[Return Cached ExprCode]
    B -->|No| D[Create Fresh Variables]
    D --> E[Call doGenCode]
    E --> F{Code Size Large?}
    F -->|Yes| G[reduceCodeSize]
    F -->|No| H[Return ExprCode]
    G --> I[Extract to Function]
    I --> J[addNewFunction]
    J --> K[Generate Function Call]
    K --> H
    H --> L[Add Comment]
    L --> M[Final ExprCode]
```

### Compilation and Caching

```mermaid
graph TD
    A[CodeGenerator.compile] --> B{Check Cache}
    B -->|Hit| C[Return Cached Class]
    B -->|Miss| D[doCompile]
    D --> E[Create ClassBodyEvaluator]
    E --> F[Configure Janino]
    F --> G[Set Parent ClassLoader]
    G --> H[Set Default Imports]
    H --> I[Set Extended Class]
    I --> J[evaluator.cook]
    J --> K{Compilation Success?}
    K -->|Yes| L[updateAndGetCompilationStats]
    K -->|No| M[Throw CompileException]
    L --> N[Extract Bytecode]
    N --> O[Analyze Methods]
    O --> P[Calculate Max Size]
    P --> Q[Return Stats]
    Q --> R[Instantiate Class]
    R --> S[Store in Cache]
    S --> C
```

This comprehensive analysis documents Spark's whole-stage code generation system in detail, providing insights into one of the most sophisticated runtime code generation frameworks in modern data processing engines.
