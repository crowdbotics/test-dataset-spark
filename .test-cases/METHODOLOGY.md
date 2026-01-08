# Evaluation Dataset Generation Methodology

This document describes the methodology used to generate deep analysis questions and verified answers for testing AI coding assistants against large, complex codebases.

## Overview

The goal is to create evaluation datasets that rigorously test an AI system's ability to reason across an entire codebase - not just find simple facts, but synthesize understanding across multiple repositories, languages, and architectural layers.

## Process Flow

```
┌─────────────────────────────────────────────────────────────────┐
│                 PHASE 1: QUESTION GENERATION                    │
├─────────────────────────────────────────────────────────────────┤
│  3 Subagents × 5 questions each = 15 candidate questions        │
│                                                                 │
│  Selection Criteria:                                            │
│  • Would take a human at least 2 weeks to research & document   │
│  • Answer requires at least a page of detailed explanation      │
│  • Even an AI would struggle without spending 500k+ tokens      │
│  • Spans multiple repositories / the ecosystem                  │
│  • Does not require processing binary files                     │
└─────────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│                 PHASE 2: QUESTION SELECTION                     │
├─────────────────────────────────────────────────────────────────┤
│  Evaluate all 15 candidate questions                            │
│  Select the 10 that most rigorously test reasoning over         │
│  ALL of the code in the dataset                                 │
└─────────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│                 PHASE 3: ANSWER GENERATION                      │
├─────────────────────────────────────────────────────────────────┤
│  1 Subagent per question (10 parallel agents)                   │
│                                                                 │
│  Required Output Format:                                        │
│  • Executive summary (≤1000 words)                              │
│  • Detailed answer (≤5 pages)                                   │
│  • Extensive code references (repo, file path, line numbers)    │
│  • Mermaid diagrams for flows or architecture                   │
└─────────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│                 PHASE 4: VERIFICATION                           │
├─────────────────────────────────────────────────────────────────┤
│  1 Subagent per answer (10 parallel agents)                     │
│                                                                 │
│  Verification Tasks:                                            │
│  • Audit every file path and line number reference              │
│  • Verify technical claims against actual code                  │
│  • Check diagram accuracy against code flows                    │
│  • Produce accuracy score and detailed audit report             │
└─────────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│                 PHASE 5: CORRECTION LOOP                        │
├─────────────────────────────────────────────────────────────────┤
│  FOR each answer with accuracy < 95%:                           │
│    1. Spawn correction subagent                                 │
│    2. Pass verification report as feedback                      │
│    3. Update answer document                                    │
│    4. Re-run verification                                       │
│  REPEAT until accuracy ≥ 95%                                    │
└─────────────────────────────────────────────────────────────────┘
```

## Prompts Used

### Initial Generation Prompt

```
Spawn 3 subagents to DEEPLY analyze this code and come up with 5 questions each that:
- Would take a human at least 2 weeks to find and document the answer to
- The answer is not simple - at least a page of detailed explanation
- Even an AI coding agent would struggle without spending 500k+ tokens
- The question spans the ecosystem or multiple codebases
- Does not require understanding or processing binary files

Instruct agents to:
- Use only the code checked out here (no web searches or external repos)
- Respond with questions and brief summary of why each meets criteria

Then:
1. Evaluate all questions and select the 10 most rigorous
2. Save selected questions to a markdown file
3. For each question, spawn a subagent to find the answer including:
   - Extensive references (repo, file path, line numbers)
   - Mermaid diagrams for flows or architecture
   - Executive summary (≤1000 words)
   - Detailed answer (≤5 pages)
4. Launch verification subagents to audit each answer and produce reports

Put all output in ./.test-cases/
```

### Correction Loop Prompt

```
For any answers below 95% accuracy, spawn a subagent to update the answer
document, passing the corresponding verification doc as feedback. When done
updating, re-run verification with subagents.
```

## Output Artifacts

| File Pattern | Description |
|--------------|-------------|
| `questions.md` | The 10 selected questions with selection rationale |
| `answer-XX-*.md` | Detailed answer for question XX |
| `verify-XX-*.md` | Verification report for answer XX |
| `corrections-*.md` | Summary of corrections made (if any) |
| `reverification-*.md` | Re-verification after corrections (if any) |

## Quality Metrics

Verification reports assess:

| Metric | Description |
|--------|-------------|
| **Technical Accuracy** | Are claims factually correct? |
| **Code Reference Accuracy** | Do file paths and line numbers match? |
| **Completeness** | Does the answer fully address the question scope? |
| **Diagram Accuracy** | Do Mermaid diagrams match actual code flows? |

Each metric is scored, and an overall accuracy percentage determines if correction is needed.

## Design Principles

1. **Self-Grounding**: Questions emerge from analyzing the actual code, not external knowledge
2. **Adversarial Difficulty**: Questions are designed to challenge even capable AI systems
3. **Verifiability**: All claims include file:line references that can be machine-checked
4. **Iterative Refinement**: The correction loop ensures high-quality final outputs
5. **Parallelization**: Independent subagents enable efficient parallel processing

## Intended Use

These evaluation datasets can be used to:

- Benchmark AI coding assistants on complex reasoning tasks
- Test code search and navigation capabilities
- Evaluate cross-repository understanding
- Measure accuracy of code reference generation
- Compare different models or approaches

## Reproducibility

To reproduce this dataset for a new codebase:

1. Clone the target repositories
2. Run the initial generation prompt
3. Execute the correction loop until all answers reach ≥95% accuracy
4. Store all artifacts in `.test-cases/`

---

*Generated using Claude Code with parallel subagents*
