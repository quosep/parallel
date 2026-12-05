# Quantulate-X Parallel

Bounded parallel execution for independent Quantulate-X circuit jobs.

The crate parallelizes independent QCI circuits while delegating each circuit's
actual execution to QSim or to a caller-supplied synchronous function. It does
not select backends, rewrite circuits, or parallelize operations inside a
single circuit.

## Why Rayon

QSim's execution contract is synchronous and primarily CPU-bound. Rayon
provides a reusable fixed-size worker pool and indexed parallel iteration,
which fits batch execution without introducing an async runtime into the core
execution path. Tokio remains appropriate for asynchronous orchestration and
I/O; it is not required to parallelize these synchronous simulation jobs.

## Quick start

~~~rust
use quantulate_x_qci::{Circuit, Gate, GateOperation, Operation};
use quantulate_x_qsim::{ExecutionMode, ExecutionRequest, StateVectorBackend};
use quantulate_x_parallel::{ExecutionJob, JobId, JobOutcome, ParallelExecutor};

let mut circuit = Circuit::new(1);
circuit.operations.push(Operation::Gate(GateOperation::new(Gate::H, vec![0])));

let request = ExecutionRequest::new(ExecutionMode::StateVector, 123);
let jobs = [
    ExecutionJob::new(JobId::new(0), &circuit, request),
    ExecutionJob::new(JobId::new(1), &circuit, request),
];

let executor = ParallelExecutor::new(2)?;
let results = executor.execute_qsim(&jobs, &StateVectorBackend, None)?;

for result in results {
    match result.outcome {
        JobOutcome::Completed(Ok(output)) => println!("{}: {:?}", result.id.get(), output),
        JobOutcome::Completed(Err(error)) => eprintln!("{}: {error}", result.id.get()),
        JobOutcome::Panicked => eprintln!("{}: backend panicked", result.id.get()),
        JobOutcome::Cancelled => eprintln!("{}: cancelled before dispatch", result.id.get()),
    }
}
# Ok::<(), Box<dyn std::error::Error>>(())
~~~

## Contract

- The caller assigns a unique JobId to each job. Duplicate IDs reject the batch
  before any job starts.
- Each job contains a borrowed QCI circuit and an exact QSim ExecutionRequest;
  the circuit is not cloned or mutated.
- max_parallelism bounds the worker count in the executor's dedicated pool.
- Results preserve input order, not completion order.
- An ordinary execution error is attached to its own job. Other jobs continue.
- A panic is caught per job when the process uses panic unwinding. With
  panic = abort, process-level abort semantics still apply.
- Cancellation is cooperative at dispatch boundaries. Jobs that observe a
  cancelled token before starting are marked Cancelled; already-running
  synchronous execution is not forcibly interrupted.
- The executor is reusable across batches. The caller owns its lifecycle and
  chooses the backend before submission.

## Backend and planner boundaries

QPlanner remains responsible for choosing a compatible backend. QSim remains
responsible for validating and executing one request. Parallel owns only the
batch scheduling boundary. execute_qsim accepts a shared concrete backend
that implements Sync; execute_with is available for other integrations.

The initial API intentionally does not accept BackendRegistry directly:
QSim's backend trait objects are not currently declared Sync, so sharing an
arbitrary registry across Rayon workers would overstate the thread-safety
contract. Built-in concrete backends and caller-provided thread-safe adapters
can be used without changing QSim's global backend trait contract.

## Performance notes

Parallel execution is not automatically faster. Small circuits may cost less
to execute sequentially; dense statevectors may become memory-bandwidth or
memory-capacity bound when several jobs run simultaneously. Choose a worker
limit based on available CPU and memory, then measure with the Quantulate-X
benchmarks. This crate makes no speedup claim.

## License

Apache-2.0
