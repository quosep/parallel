# Parallel execution design

## Scope

Parallel executes a batch of independent circuits. It does not introduce
parallel gate semantics, change QCI, choose a backend, or schedule distributed
workers. Its unit of parallelism is one (Circuit, ExecutionRequest) pair.

## Data flow

1. The caller builds QCI circuits.
2. QPlanner (or the caller's explicit policy) chooses a compatible backend.
3. The caller submits jobs with unique stable IDs and exact QSim requests.
4. Parallel dispatches jobs to a bounded Rayon pool.
5. QSim executes each job through its existing backend contract.
6. Parallel returns per-job outcomes in submission order.

## Concurrency and determinism

Execution completion order is intentionally unspecified. The returned vector
is in the same order as the input slice, and each entry retains its
caller-assigned JobId. A job's random seed is not rewritten or derived by
Parallel; the exact request is forwarded unchanged.

The executor owns a dedicated fixed-size Rayon pool. Callers should avoid
oversubscribing the machine by creating many pools with large worker counts.

## Failure isolation

QSim errors are preserved per job. A panic is caught around each individual
execution and converted to Panicked under unwind panic strategy. Duplicate
job IDs are rejected before dispatch.

## Cancellation

Cancellation is checked immediately before each job invokes its executor.
This is cooperative: an already-running synchronous backend call is allowed
to finish. Parallel does not promise preemption of CPU-bound kernels.

## Thread-safety boundary

The QSim ExecutionBackend trait itself does not require Send + Sync. To avoid
imposing a new global constraint on every third-party backend, execute_qsim
accepts a concrete backend type that is Sync. The lower-level execute_with
method lets an integration provide its own concurrency-safe closure. A future
QSim capability contract may define explicitly shareable backend handles if
needed.
