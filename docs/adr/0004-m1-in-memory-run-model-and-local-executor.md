# ADR-0004: M1 in-memory run model and single-coordinator local executor

- Status: Accepted
- Date: 2026-12-05
- Milestone: M1

## Context

Before persistence and remote workers exist, M1 must prove the scheduling semantics: cycle rejection, fan-out, fan-in, fail-fast, and bounded parallel execution. These semantics must stay identical once state moves into PostgreSQL in M2.

## Decision

1. **Validation:** `DagValidator` rejects bad metadata, empty or oversized workflows (default limit 200 tasks), malformed or duplicate ids, unregistered task types, unknown, self or duplicate dependencies, and cycles. Cycle detection and ordering use Kahn's algorithm in O(V+E) with a FIFO queue seeded in declaration order, which gives a deterministic topological order. One concrete cycle is extracted for the error message.
2. **Readiness via remaining-parent counters:** counters are derived from the edges at run start. A success decrements each child's counter. Because SUCCEEDED is only reachable from RUNNING, a duplicate completion is rejected before any counter changes, so dependencies cannot be released twice. In M2 the same rule becomes a guarded SQL update inside the run-locked transaction.
3. **`WorkflowRun` is a single-owner aggregate:** it is not thread-safe, and every method validates before it mutates. In M1 its owner is the executor's coordinator thread; from M2 it is a transaction holding the run row lock.
4. **Fail-fast:** the first terminal failure skips PENDING, READY and RETRY_WAIT tasks and moves the run to FAILING, or to FAILED if nothing is running. In-flight tasks may finish. Their results are recorded but release nothing. Nothing is rolled back.
5. **`LocalExecutor`:** the calling thread is the coordinator. Handlers run on a fixed pool of `maxConcurrency` threads and send completions back through a `LinkedBlockingQueue`. Per run, at most `maxConcurrency` tasks are dispatched at once.
6. **Handler contract:** registered types only. A thrown exception, a `null` result or `TaskResult.Failure` fails the task. Each task receives the run input plus the outputs of its direct parents, with no expression language. `TaskContext.idempotencyKey()` is `runId:taskId`, independent of the attempt number.

## Alternatives considered

- *Lock-protected shared run state with handlers updating it directly*: more contention and more interleavings to reason about. A single coordinator makes ordering explicit and mirrors "one transaction at a time per run" in M2.
- *Recomputing readiness by scanning all parents on each completion*: simpler, but O(parents) per child per completion. The counters match the planned schema. The scan stays an option for reconciliation.
- *`CompletableFuture` composition per edge*: hides the state machine inside future callbacks, which makes fail-fast and duplicate handling harder to see and test.

## Consequences / limitations (M1)

- No durability: all progress is lost if the JVM exits.
- No retries, timeouts or cancellation. A handler that never returns blocks its run. Retries and timeouts arrive in M4.
- The RETRY_WAIT state is defined and tested in the transition table, but M1 never enters it.
