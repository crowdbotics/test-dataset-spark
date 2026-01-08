# Comprehensive Analysis of Spark's Whole-Stage Code Generation System

## Executive Summary

Apache Spark's whole-stage code generation (WSCG) is a sophisticated compilation framework that transforms physical query plans into optimized Java bytecode at runtime. This system eliminates the overhead of interpreted execution by fusing multiple operators into single, optimized functions that process data in tight loops - much like hand-written code.

### Core Architecture

The WSCG system is built around several key components:

1. **CodegenSupport Trait** (`WholeStageCodegenExec.scala` lines 47-422): Defines the produce/consume protocol that enables operators to generate code collaboratively. Operators implement `doProduce()` to generate code that iterates over input data and `doConsume()` to process rows passed from child operators.

2. **CodegenContext** (`CodeGenerator.scala` lines 136-1363): The central context class that manages all aspects of code generation including variable naming, mutable state tracking, subexpression elimination, function splitting, and inner class management.

3. **WholeStageCodegenExec** (`WholeStageCodegenExec.scala` lines 635-863): The physical operator that wraps a subtree of codegen-capable operators and orchestrates the code generation process. It produces a `BufferedRowIterator` subclass that processes rows efficiently.

4. **Specialized Generators**: Four key code generators handle specific use cases:
   - `GenerateUnsafeProjection`: Converts expressions to UnsafeRow format
   - `GenerateMutableProjection`: Creates mutable row projections
   - `GeneratePredicate`: Generates boolean predicate evaluation
   - `GenerateOrdering`: Creates row comparison functions

### Key Mechanisms

**Produce/Consume Protocol**: The WSCG system uses a push-based data flow model. `produce()` generates the outer loop structure, while `consume()` generates the code to process each row. This creates a pipeline where data flows upward through operators without virtual method calls.

**Subexpression Elimination**: The `EquivalentExpressions` class identifies common subexpressions that appear multiple times. These are computed once and their results stored in variables for reuse, reducing redundant computation.

**JVM Limit Handling**: The system includes multiple safeguards for JVM bytecode limits:
- Method splitting when functions exceed 8KB (64KB JVM limit)
- Inner class generation when outer class exceeds 1MB
- Fallback to interpreted execution when compiled code exceeds limits
- Configurable thresholds via `spark.sql.codegen.hugeMethodLimit`

**Janino Compiler Integration**: Generated Java source code is compiled at runtime using the Janino compiler. Compiled classes are cached using a `NonFateSharingCache` to avoid recompilation of identical code across queries.

### Expression Type Support

The codebase supports 450+ expression types. Most expressions implement `doGenCode()` directly, generating specialized Java code. Expressions that cannot be efficiently code-generated extend `CodegenFallback`, which wraps interpreted `eval()` calls in generated code.

### Stage Breaking Logic

`CollapseCodegenStages` determines when to break codegen stages. Stages break at:
- Operators that don't support codegen
- Operators with too many fields (configurable via `spark.sql.codegen.maxFields`)
- Expressions containing `CodegenFallback` implementations
- Special operators like `SortMergeJoinExec` and `ShuffledHashJoinExec` that process children separately

This architecture enables Spark SQL to achieve performance comparable to hand-optimized code while maintaining the flexibility of a declarative query interface.

---

## Detailed Analysis

### 1. The CodegenSupport Trait and Produce/Consume Protocol

The `CodegenSupport` trait (`WholeStageCodegenExec.scala` lines 47-422) is the foundation of Spark's whole-stage code generation. It defines a push-based code generation model where operators collaborate to generate a single Java function.

#### The Produce Method (lines 94-101)

```scala
final def produce(ctx: CodegenContext, parent: CodegenSupport): String = executeQuery {
  this.parent = parent
  ctx.freshNamePrefix = variablePrefix
  s"""
     |${ctx.registerComment(s"PRODUCE: ${this.simpleString(conf.maxToStringFields)}")}
     |${doProduce(ctx)}
   """.stripMargin
}
```

The `produce()` method:
1. Sets the parent reference for upward data flow
2. Configures a variable name prefix based on operator type (e.g., "hashAgg", "bhj", "scan")
3. Calls the operator-specific `doProduce()` implementation

#### The doProduce Method Pattern

Operators implement `doProduce()` to generate iteration code. For example, `InputRDDCodegen` (lines 464-495):

```scala
override def doProduce(ctx: CodegenContext): String = {
  val input = ctx.addMutableState("scala.collection.Iterator", "input",
    v => s"$v = inputs[0];", forceInline = true)
  val row = ctx.freshName("row")

  s"""
     | while ($limitNotReachedCond $input.hasNext()) {
     |   InternalRow $row = (InternalRow) $input.next();
     |   ${consume(ctx, outputVars, if (createUnsafeProjection) null else row).trim}
     |   ${shouldStopCheckCode}
     | }
   """.stripMargin
}
```

#### The Consume Method (lines 153-207)

```scala
final def consume(ctx: CodegenContext, outputVars: Seq[ExprCode], row: String = null): String = {
  val inputVarsCandidate = if (outputVars != null) {
    outputVars.map(_.copy())
  } else {
    // Generate code to extract columns from the row
    output.zipWithIndex.map { case (attr, i) =>
      BoundReference(i, attr.dataType, attr.nullable).genCode(ctx)
    }
  }

  val rowVar = prepareRowVar(ctx, row, outputVars)
  ctx.currentVars = inputVars
  val evaluated = evaluateRequiredVariables(output, inputVars, parent.usedInputs)

  // Optionally split into separate function
  val consumeFunc = if (confEnabled && requireAllOutput && isValidParamLength) {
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

The `consume()` method:
1. Prepares input variables (either from column variables or extracted from a row)
2. Evaluates only the variables the parent actually needs (`usedInputs`)
3. Optionally wraps consumption in a separate function to reduce method size
4. Calls the parent's `doConsume()` implementation

#### Data Flow Example: Filter Operator

`FilterExec` (basicPhysicalOperators.scala lines 220-301) demonstrates the pattern:

```scala
case class FilterExec(condition: Expression, child: SparkPlan)
  extends UnaryExecNode with CodegenSupport {

  // Only evaluate inputs when needed (short-circuit optimization)
  override def usedInputs: AttributeSet = AttributeSet.empty

  protected override def doProduce(ctx: CodegenContext): String = {
    child.asInstanceOf[CodegenSupport].produce(ctx, this)
  }

  override def doConsume(ctx: CodegenContext, input: Seq[ExprCode], row: ExprCode): String = {
    val numOutput = metricTerm(ctx, "numOutputRows")
    val predicateCode = generatePredicateCode(ctx, child.output, input, ...)

    s"""
       |do {
       |  $predicateCode
       |  $numOutput.add(1);
       |  ${consume(ctx, resultVars)}
       |} while (false);
     """.stripMargin
  }
}
```

### 2. CodeGenerator and Variable Management

The `CodegenContext` class (`CodeGenerator.scala` lines 136-1363) is the central state manager for code generation.

#### Variable Scoping and Mutable State (lines 186-312)

Variables are managed through several mechanisms:

1. **Inlined Mutable States** - Primitive types stored directly as class fields:
```scala
private[catalyst] val inlinedMutableStates: mutable.ArrayBuffer[(String, String)] = ...
```

2. **Compacted Array States** - Non-primitive types stored in arrays to reduce field count:
```scala
private[catalyst] val arrayCompactedMutableStates: mutable.Map[String, MutableStateArrays] = ...
```

3. **Fresh Name Generation** (lines 595-604):
```scala
def freshName(name: String): String = synchronized {
  val fullName = if (freshNamePrefix == "") name else s"${freshNamePrefix}_$name"
  val id = freshNameIds.getOrElse(fullName, 0)
  freshNameIds(fullName) = id + 1
  s"${fullName}_$id"
}
```

#### Subexpression Elimination (lines 1144-1258)

The `subexpressionEliminationForWholeStageCodegen()` method identifies and optimizes repeated expressions:

```scala
def subexpressionEliminationForWholeStageCodegen(expressions: Seq[Expression]): SubExprCodes = {
  val equivalentExpressions: EquivalentExpressions = new EquivalentExpressions
  expressions.foreach(equivalentExpressions.addExprTree(_))

  val commonExprs = equivalentExpressions.getCommonSubexpressions

  // Generate code for each common subexpression
  commonExprs.map { expr =>
    withSubExprEliminationExprs(localSubExprEliminationExprs.toMap) {
      val eval = expr.genCode(this)
      val state = SubExprEliminationState(eval, childrenSubExprs.toSeq)
      localSubExprEliminationExprs.put(ExpressionEquals(expr), state)
      Seq(eval)
    }
  }

  // If code is too large, split into functions
  if (needSplit && isValidParamLength) {
    // Generate separate function for each subexpression
    val fnName = freshName("subExpr")
    val fn = s"""
       |private void $fnName(${argList.mkString(", ")}) {
       |  ${eval.code}
       |  $value = ${eval.value};
       |}
       """.stripMargin
  }

  SubExprCodes(subExprsMap.toMap, exprCodes.flatten)
}
```

#### Function Splitting (lines 921-970)

When generated code exceeds thresholds, it's split into multiple functions:

```scala
def splitExpressions(
    expressions: Seq[String],
    funcName: String,
    arguments: Seq[(String, String)],
    returnType: String = "void"): String = {

  val blocks = buildCodeBlocks(expressions)  // Split based on methodSplitThreshold

  if (blocks.length == 1) {
    blocks.head  // Inline if small enough
  } else {
    // Generate separate functions for each block
    val functions = blocks.zipWithIndex.map { case (body, i) =>
      val name = s"${func}_$i"
      val code = s"""
         |private $returnType $name($argString) {
         |  ${makeSplitFunction(body)}
         |}
       """.stripMargin
      addNewFunctionInternal(name, code, inlineToOuterClass = false)
    }
    foldFunctions(functionCalls)
  }
}
```

### 3. Specialized Code Generators

#### GenerateUnsafeProjection (GenerateUnsafeProjection.scala)

Generates code to convert expressions to `UnsafeRow` format (lines 286-316):

```scala
def createCode(ctx: CodegenContext, expressions: Seq[Expression],
               useSubexprElimination: Boolean = false): ExprCode = {
  val exprEvals = ctx.generateExpressions(expressions, useSubexprElimination)
  val exprSchemas = expressions.map(e => Schema(e.dataType, e.nullable))

  val rowWriter = ctx.addMutableState(rowWriterClass, "rowWriter",
    v => s"$v = new $rowWriterClass(${expressions.length}, ${numVarLenFields * 32});")

  val evalSubexpr = ctx.subexprFunctionsCode
  val writeExpressions = writeExpressionsToBuffer(ctx, ctx.INPUT_ROW, exprEvals, ...)

  val code = code"""
     |$rowWriter.reset();
     |$evalSubexpr
     |$writeExpressions
   """.stripMargin
  ExprCode(code, FalseLiteral, JavaCode.expression(s"$rowWriter.getRow()", classOf[UnsafeRow]))
}
```

#### GenerateMutableProjection (GenerateMutableProjection.scala)

Generates mutable row projections (lines 56-151):

```scala
private def create(expressions: Seq[Expression], useSubexprElimination: Boolean): MutableProjection = {
  val ctx = newCodeGenContext()
  val exprVals = ctx.generateExpressions(validExpr.map(_._1), useSubexprElimination)

  // Generate projection and update code
  val projectionCodes = validExpr.zip(exprVals).map { case ((e, i), ev) =>
    val value = JavaCode.global(ctx.addMutableState(javaType(e.dataType), "value"), e.dataType)
    val code = s"""${ev.code}; $value = ${ev.value};"""
    val update = CodeGenerator.updateColumn("mutableRow", e.dataType, i, ExprCode(isNull, value), ...)
    (code, update)
  }

  // Split if needed
  val allProjections = ctx.splitExpressionsWithCurrentInputs(projectionCodes.map(_._1))
  val allUpdates = ctx.splitExpressionsWithCurrentInputs(projectionCodes.map(_._2))
}
```

#### GeneratePredicate (GeneratePredicate.scala)

Generates boolean predicate evaluation (lines 37-78):

```scala
protected def create(predicate: Expression, useSubexprElimination: Boolean): BasePredicate = {
  val ctx = newCodeGenContext()
  val eval = ctx.generateExpressions(Seq(predicate), useSubexprElimination).head
  val evalSubexpr = ctx.subexprFunctionsCode

  val codeBody = s"""
    class SpecificPredicate extends BasePredicate {
      public boolean eval(InternalRow ${ctx.INPUT_ROW}) {
        $evalSubexpr
        ${eval.code}
        return !${eval.isNull} && ${eval.value};
      }
    }"""
}
```

#### GenerateOrdering (GenerateOrdering.scala)

Generates row comparison functions (lines 83-143):

```scala
def genComparisons(ctx: CodegenContext, ordering: Seq[SortOrder]): String = {
  val rowAKeys = createOrderKeys(ctx, "a", ordering)
  val rowBKeys = createOrderKeys(ctx, "b", ordering)

  val comparisons = rowAKeys.zip(rowBKeys).zipWithIndex.map { case ((l, r), i) =>
    val dt = ordering(i).child.dataType
    val asc = ordering(i).isAscending
    s"""
        |${l.code}
        |${r.code}
        |if (${l.isNull} && ${r.isNull}) {
        |  // Nothing
        |} else if (${l.isNull}) {
        |  return $lRetValue;
        |} else if (${r.isNull}) {
        |  return $rRetValue;
        |} else {
        |  int comp = ${ctx.genComp(dt, l.value, r.value)};
        |  if (comp != 0) {
        |    return ${if (asc) "comp" else "-comp"};
        |  }
        |}
    """.stripMargin
  }

  ctx.splitExpressions(expressions = comparisons, funcName = "compare", ...)
}
```

### 4. WholeStageCodegenExec Stage Breaking

The `CollapseCodegenStages` rule (`WholeStageCodegenExec.scala` lines 906-987) determines codegen boundaries.

#### Support Check (lines 910-927)

```scala
private def supportCodegen(e: Expression): Boolean = e match {
  case e: LeafExpression => true
  case e: CodegenFallback => false  // Cannot codegen
  case _ => true
}

private def supportCodegen(plan: SparkPlan): Boolean = plan match {
  case plan: CodegenSupport if plan.supportCodegen =>
    val willFallback = plan.expressions.exists(_.exists(e => !supportCodegen(e)))
    val hasTooManyOutputFields = WholeStageCodegenExec.isTooManyFields(conf, plan.schema)
    val hasTooManyInputFields = plan.children.exists(p =>
      WholeStageCodegenExec.isTooManyFields(conf, p.schema))
    !willFallback && !hasTooManyOutputFields && !hasTooManyInputFields
  case _ => false
}
```

#### Stage Insertion (lines 932-947)

```scala
private def insertInputAdapter(plan: SparkPlan): SparkPlan = {
  plan match {
    case p if !supportCodegen(p) =>
      InputAdapter(insertWholeStageCodegen(p))
    case j: SortMergeJoinExec =>
      // Children process separately
      j.withNewChildren(j.children.map(child => InputAdapter(insertWholeStageCodegen(child))))
    case j: ShuffledHashJoinExec =>
      // Children process separately
      j.withNewChildren(j.children.map(child => InputAdapter(insertWholeStageCodegen(child))))
    case p => p.withNewChildren(p.children.map(insertInputAdapter))
  }
}
```

### 5. Fallback Mechanisms

#### Compile-Time Fallback (WholeStageCodegenExec.scala lines 732-754)

```scala
override def doExecute(): RDD[InternalRow] = {
  val (ctx, cleanedSource) = doCodeGen()

  val (_, compiledCodeStats) = try {
    CodeGenerator.compile(cleanedSource)
  } catch {
    case NonFatal(_) if !Utils.isTesting && conf.codegenFallback =>
      logWarning(log"Whole-stage codegen disabled for plan (id=${codegenStageId})...")
      return child.execute()  // Fallback to interpreted
  }

  // Check method size limit
  if (compiledCodeStats.maxMethodCodeSize > conf.hugeMethodLimit) {
    logInfo(log"Found too long generated codes and JIT optimization might not work...")
    return child.execute()  // Fallback to interpreted
  }
  ...
}
```

#### Expression-Level Fallback (CodeGeneratorWithInterpretedFallback.scala)

```scala
abstract class CodeGeneratorWithInterpretedFallback[IN, OUT] {
  def createObject(in: IN): OUT = {
    val fallbackMode = SQLConf.get.codegenFactoryMode

    fallbackMode match {
      case CodegenObjectFactoryMode.CODEGEN_ONLY =>
        createCodeGeneratedObject(in)
      case CodegenObjectFactoryMode.NO_CODEGEN =>
        createInterpretedObject(in)
      case _ =>
        try {
          createCodeGeneratedObject(in)
        } catch {
          case NonFatal(e) =>
            logWarning("Expr codegen error and falling back to interpreter mode", e)
            createInterpretedObject(in)
        }
    }
  }
}
```

#### CodegenFallback Trait (CodegenFallback.scala)

```scala
trait CodegenFallback extends Expression {
  protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val input = if (this.isInstanceOf[LeafExpression]) "null" else ctx.INPUT_ROW
    val idx = ctx.references.length
    ctx.references += this  // Store expression for runtime eval

    val objectTerm = ctx.freshName("obj")
    if (nullable) {
      ev.copy(code = code"""
        Object $objectTerm = ((Expression) references[$idx]).eval($input);
        boolean ${ev.isNull} = $objectTerm == null;
        $javaType ${ev.value} = ${CodeGenerator.defaultValue(this.dataType)};
        if (!${ev.isNull}) {
          ${ev.value} = (${CodeGenerator.boxedType(this.dataType)}) $objectTerm;
        }""")
    }
  }
}
```

### 6. Janino Compiler Integration and Caching

#### Compilation (CodeGenerator.scala lines 1502-1563)

```scala
private[this] def doCompile(code: CodeAndComment): (GeneratedClass, ByteCodeStats) = {
  val evaluator = new ClassBodyEvaluator()

  val parentClassLoader = new ParentClassLoader(Utils.getContextOrSparkClassLoader)
  evaluator.setParentClassLoader(parentClassLoader)
  evaluator.setClassName("org.apache.spark.sql.catalyst.expressions.GeneratedClass")
  evaluator.setDefaultImports(
    classOf[Platform].getName,
    classOf[InternalRow].getName,
    classOf[UnsafeRow].getName,
    classOf[UTF8String].getName,
    classOf[Decimal].getName,
    // ... more imports
  )
  evaluator.setExtendedClass(classOf[GeneratedClass])

  try {
    evaluator.cook("generated.java", code.body)
    updateAndGetCompilationStats(evaluator)
  } catch {
    case e: InternalCompilerException =>
      throw QueryExecutionErrors.internalCompilerError(e)
    case e: CompileException =>
      throw QueryExecutionErrors.compilerError(e)
  }

  (evaluator.getClazz().getConstructor().newInstance().asInstanceOf[GeneratedClass], codeStats)
}
```

#### Caching (CodeGenerator.scala lines 1634-1649)

```scala
private val cache = {
  val loadFunc: ((HashableWeakReference, CodeAndComment)) => (GeneratedClass, ByteCodeStats) = {
    case (_, code) =>
      val startTime = System.nanoTime()
      val result = doCompile(code)
      val duration = endTime - startTime
      CodegenMetrics.METRIC_COMPILATION_TIME.update(timeMs.toLong)
      logInfo(log"Code generated in ${MDC(TOTAL_TIME, timeMs)} ms")
      _compileTime.add(duration)
      result
  }
  NonFateSharingCache(loadFunc, SQLConf.get.codegenCacheMaxEntries)
}
```

### 7. Expression Type Interaction

The codebase contains 450+ expression types. The `Expression.genCode()` method (`Expression.scala` lines 216-238) is the entry point:

```scala
def genCode(ctx: CodegenContext): ExprCode = {
  // Check for subexpression elimination
  ctx.subExprEliminationExprs.get(ExpressionEquals(this)).map { subExprState =>
    ExprCode(ctx.registerComment(this.toString), subExprState.eval.isNull, subExprState.eval.value)
  }.getOrElse {
    val isNull = ctx.freshName("isNull")
    val value = ctx.freshName("value")
    val eval = doGenCode(ctx, ExprCode(JavaCode.isNullVariable(isNull), JavaCode.variable(value, dataType)))
    reduceCodeSize(ctx, eval)
    if (eval.code.toString.nonEmpty) {
      eval.copy(code = ctx.registerComment(this.toString) + eval.code)
    } else {
      eval
    }
  }
}
```

The `EquivalentExpressions` class handles expression deduplication for subexpression elimination:

```scala
class EquivalentExpressions(...) {
  private def childrenToRecurse(expr: Expression): Seq[Expression] = expr match {
    case _: CodegenFallback => Nil  // Don't recurse into fallback expressions
    case c: ConditionalExpression => c.alwaysEvaluatedInputs
    case other => other.children
  }
}
```

---

## Code References

### Core Code Generation Files

| File | Lines | Description |
|------|-------|-------------|
| `sql/core/src/main/scala/org/apache/spark/sql/execution/WholeStageCodegenExec.scala` | 47-422 | CodegenSupport trait, produce/consume protocol |
| `sql/core/src/main/scala/org/apache/spark/sql/execution/WholeStageCodegenExec.scala` | 635-863 | WholeStageCodegenExec operator |
| `sql/core/src/main/scala/org/apache/spark/sql/execution/WholeStageCodegenExec.scala` | 906-987 | CollapseCodegenStages rule |
| `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/CodeGenerator.scala` | 136-1363 | CodegenContext class |
| `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/CodeGenerator.scala` | 1435-1649 | CodeGenerator object, compilation, caching |

### Specialized Generators

| File | Lines | Description |
|------|-------|-------------|
| `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/GenerateUnsafeProjection.scala` | 34-381 | UnsafeRow projection generator |
| `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/GenerateMutableProjection.scala` | 33-152 | Mutable projection generator |
| `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/GeneratePredicate.scala` | 25-78 | Predicate generator |
| `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/GenerateOrdering.scala` | 37-222 | Ordering generator |

### Supporting Classes

| File | Lines | Description |
|------|-------|-------------|
| `sql/core/src/main/java/org/apache/spark/sql/execution/BufferedRowIterator.java` | 33-98 | Base class for generated iterators |
| `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/CodegenFallback.scala` | 26-66 | Fallback trait for non-codegen expressions |
| `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/CodeGeneratorWithInterpretedFallback.scala` | 37-61 | Interpreted fallback mechanism |
| `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Expression.scala` | 216-280 | Expression.genCode() method |
| `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/EquivalentExpressions.scala` | 35-200 | Subexpression elimination |

### Physical Operator Examples

| File | Lines | Description |
|------|-------|-------------|
| `sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala` | 42-119 | ProjectExec with codegen |
| `sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala` | 220-301 | FilterExec with codegen |

---

## Architecture Diagrams

### Whole-Stage Code Generation Flow

```mermaid
flowchart TB
    subgraph Planning["Query Planning Phase"]
        LP[Logical Plan] --> PP[Physical Plan]
        PP --> CCS[CollapseCodegenStages Rule]
        CCS --> WSCE[WholeStageCodegenExec]
    end

    subgraph CodeGen["Code Generation Phase"]
        WSCE --> DoCG[doCodeGen]
        DoCG --> CTX[CodegenContext]
        CTX --> PROD[produce]
        PROD --> CONS[consume]
        CONS --> JAVA[Generated Java Code]
    end

    subgraph Compile["Compilation Phase"]
        JAVA --> JAN[Janino Compiler]
        JAN --> CACHE{Cache Hit?}
        CACHE -->|Yes| CACHED[Cached Class]
        CACHE -->|No| COMP[Compile]
        COMP --> BYTECODE[Java Bytecode]
        BYTECODE --> NEWCACHE[Cache Entry]
    end

    subgraph Execute["Execution Phase"]
        CACHED --> BRI[BufferedRowIterator]
        NEWCACHE --> BRI
        BRI --> ROWS[Process Rows]
    end
```

### Produce/Consume Protocol

```mermaid
sequenceDiagram
    participant WSCE as WholeStageCodegenExec
    participant Filter as FilterExec
    participant Project as ProjectExec
    participant Scan as ScanExec

    WSCE->>Filter: produce(ctx, this)
    Filter->>Project: produce(ctx, this)
    Project->>Scan: produce(ctx, this)

    Note over Scan: doProduce() generates<br/>iteration loop

    Scan->>Project: consume(ctx, vars)
    Note over Project: doConsume() generates<br/>projection code

    Project->>Filter: consume(ctx, vars)
    Note over Filter: doConsume() generates<br/>predicate check

    Filter->>WSCE: consume(ctx, vars)
    Note over WSCE: doConsume() appends<br/>row to output
```

### Code Generator Hierarchy

```mermaid
classDiagram
    class CodeGenerator~InType, OutType~ {
        <<abstract>>
        +generate(expressions, inputSchema): OutType
        #create(in: InType): OutType
        #canonicalize(in: InType): InType
        #bind(in: InType, schema): InType
    }

    class GenerateUnsafeProjection {
        +createCode(ctx, expressions): ExprCode
        +canSupport(dataType): Boolean
    }

    class GenerateMutableProjection {
        +generate(expressions, useSubexprElim): MutableProjection
    }

    class GeneratePredicate {
        +generate(expression, useSubexprElim): BasePredicate
    }

    class GenerateOrdering {
        +create(schema): BaseOrdering
        +genComparisons(ctx, ordering): String
    }

    CodeGenerator <|-- GenerateUnsafeProjection
    CodeGenerator <|-- GenerateMutableProjection
    CodeGenerator <|-- GeneratePredicate
    CodeGenerator <|-- GenerateOrdering
```

### Subexpression Elimination Flow

```mermaid
flowchart LR
    subgraph Input["Expression Tree"]
        E1["(a + b) * 2"]
        E2["(a + b) + 3"]
    end

    subgraph Analysis["EquivalentExpressions"]
        EQ[Identify Common: a + b]
        EQ --> MAP["equivalenceMap<br/>ExpressionEquals -> Stats"]
    end

    subgraph CodeGen["Generated Code"]
        SUB["subExprValue_0 = a + b;"]
        USE1["result1 = subExprValue_0 * 2;"]
        USE2["result2 = subExprValue_0 + 3;"]
    end

    E1 --> EQ
    E2 --> EQ
    MAP --> SUB
    SUB --> USE1
    SUB --> USE2
```

### JVM Limit Handling

```mermaid
flowchart TD
    subgraph Thresholds["JVM Limits"]
        T1["Method: 64KB"]
        T2["Constant Pool: 65,536"]
        T3["Class Size: ~1MB practical"]
    end

    subgraph Mitigation["Mitigation Strategies"]
        M1["splitExpressions()<br/>Split methods at 8KB"]
        M2["Inner Classes<br/>at 1MB threshold"]
        M3["Fallback to<br/>Interpreted"]
    end

    GEN[Generated Code] --> CHECK{Size Check}
    CHECK -->|Method > 8KB| M1
    CHECK -->|Class > 1MB| M2
    CHECK -->|Bytecode > hugeMethodLimit| M3

    M1 --> MULTI[Multiple Functions]
    M2 --> INNER[Nested Classes]
    M3 --> INTERP[child.execute]
```

---

## Configuration Parameters

| Configuration | Default | Description |
|---------------|---------|-------------|
| `spark.sql.codegen.wholeStage` | true | Enable whole-stage code generation |
| `spark.sql.codegen.maxFields` | 100 | Max fields before disabling codegen |
| `spark.sql.codegen.hugeMethodLimit` | 8000 | Max bytecode size for JIT |
| `spark.sql.codegen.methodSplitThreshold` | 1024 | Source code chars before split |
| `spark.sql.codegen.fallback` | true | Allow fallback to interpreted |
| `spark.sql.codegen.useIdInClassName` | true | Include stage ID in class name |
| `spark.sql.codegen.factoryMode` | FALLBACK | FALLBACK/CODEGEN_ONLY/NO_CODEGEN |
