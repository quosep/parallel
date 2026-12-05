//! Bounded parallel execution for independent Quantulate-X jobs.
//!
//! The crate parallelizes jobs, not operations within a circuit. It leaves
//! backend selection to QPlanner/the caller and delegates execution unchanged
//! to QSim or to a caller-provided function.

use quantulate_x_qci::Circuit;
use quantulate_x_qsim::{ExecutionBackend, ExecutionOutput, ExecutionRequest, SimulationError};
use rayon::prelude::*;
use rayon::{ThreadPool, ThreadPoolBuilder};
use std::collections::HashSet;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use thiserror::Error;

/// Stable caller-assigned identity for one submitted job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JobId(u64);

impl JobId {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

/// A borrowed QCI circuit and the exact QSim request to execute.
#[derive(Debug, Clone, Copy)]
pub struct ExecutionJob<'a> {
    pub id: JobId,
    pub circuit: &'a Circuit,
    pub request: ExecutionRequest,
}

impl<'a> ExecutionJob<'a> {
    pub const fn new(id: JobId, circuit: &'a Circuit, request: ExecutionRequest) -> Self {
        Self {
            id,
            circuit,
            request,
        }
    }
}

/// Cooperative cancellation flag shared with an executing batch.
///
/// Cancellation prevents jobs that have not started from being dispatched.
/// It does not forcibly interrupt a QSim call that is already executing.
#[derive(Debug, Default)]
pub struct CancellationToken {
    cancelled: AtomicBool,
}

impl CancellationToken {
    pub const fn new() -> Self {
        Self {
            cancelled: AtomicBool::new(false),
        }
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

/// Outcome for one input job. A failure or panic does not discard other jobs.
#[derive(Debug, PartialEq)]
pub enum JobOutcome<R, E> {
    Completed(Result<R, E>),
    Panicked,
    Cancelled,
}

/// Result for one job, returned in the same order as the submitted jobs.
#[derive(Debug, PartialEq)]
pub struct JobResult<R, E> {
    pub id: JobId,
    pub outcome: JobOutcome<R, E>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ParallelError {
    #[error("parallelism must be greater than zero")]
    ZeroParallelism,
    #[error("duplicate job identifier: {0}")]
    DuplicateJobId(u64),
    #[error("failed to create Rayon thread pool: {0}")]
    ThreadPoolBuild(String),
}

/// Reusable bounded worker pool for independent circuit execution jobs.
pub struct ParallelExecutor {
    pool: ThreadPool,
    max_parallelism: usize,
}

impl ParallelExecutor {
    /// Creates a dedicated Rayon pool with the requested maximum worker count.
    pub fn new(max_parallelism: usize) -> Result<Self, ParallelError> {
        if max_parallelism == 0 {
            return Err(ParallelError::ZeroParallelism);
        }
        let pool = ThreadPoolBuilder::new()
            .num_threads(max_parallelism)
            .thread_name(|index| format!("quantulate-x-parallel-{index}"))
            .build()
            .map_err(|error| ParallelError::ThreadPoolBuild(error.to_string()))?;
        Ok(Self {
            pool,
            max_parallelism,
        })
    }

    /// Creates a pool sized to the process's available logical parallelism.
    pub fn with_available_parallelism() -> Result<Self, ParallelError> {
        let count = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1);
        Self::new(count)
    }

    pub const fn max_parallelism(&self) -> usize {
        self.max_parallelism
    }

    /// Executes a batch with a caller-provided synchronous operation.
    ///
    /// Results preserve submission order even though jobs complete in arbitrary
    /// order. Ordinary errors are retained per job. Panics are caught per job
    /// when the process uses panic unwinding.
    pub fn execute_with<'a, R, E, F>(
        &self,
        jobs: &[ExecutionJob<'a>],
        cancellation: Option<&CancellationToken>,
        execute: F,
    ) -> Result<Vec<JobResult<R, E>>, ParallelError>
    where
        R: Send,
        E: Send,
        F: Fn(&Circuit, ExecutionRequest) -> Result<R, E> + Send + Sync,
    {
        validate_unique_ids(jobs)?;
        Ok(self.pool.install(|| {
            jobs.par_iter()
                .map(|job| {
                    if cancellation.is_some_and(CancellationToken::is_cancelled) {
                        return JobResult {
                            id: job.id,
                            outcome: JobOutcome::Cancelled,
                        };
                    }
                    let result =
                        catch_unwind(AssertUnwindSafe(|| execute(job.circuit, job.request)));
                    let outcome = match result {
                        Ok(result) => JobOutcome::Completed(result),
                        Err(_) => JobOutcome::Panicked,
                    };
                    JobResult {
                        id: job.id,
                        outcome,
                    }
                })
                .collect()
        }))
    }

    /// Executes jobs using one shared, thread-safe concrete QSim backend.
    ///
    /// Backend selection is intentionally not performed here. Resolve the
    /// backend before calling this method (normally through QPlanner), then
    /// pass the selected backend. The concrete backend type must be Sync.
    pub fn execute_qsim<'a, B>(
        &self,
        jobs: &[ExecutionJob<'a>],
        backend: &B,
        cancellation: Option<&CancellationToken>,
    ) -> Result<Vec<JobResult<ExecutionOutput, SimulationError>>, ParallelError>
    where
        B: ExecutionBackend + Sync,
    {
        self.execute_with(jobs, cancellation, |circuit, request| {
            backend.execute(circuit, request)
        })
    }
}

fn validate_unique_ids(jobs: &[ExecutionJob<'_>]) -> Result<(), ParallelError> {
    let mut seen = HashSet::with_capacity(jobs.len());
    for job in jobs {
        if !seen.insert(job.id) {
            return Err(ParallelError::DuplicateJobId(job.id.get()));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use quantulate_x_qci::{Gate, GateOperation, Operation};
    use quantulate_x_qsim::{ExecutionMode, StateVectorBackend};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;
    use std::time::Duration;

    fn h_circuit() -> Circuit {
        let mut circuit = Circuit::new(1);
        circuit
            .operations
            .push(Operation::Gate(GateOperation::new(Gate::H, vec![0])));
        circuit
    }

    fn jobs_for(circuits: &[Circuit]) -> Vec<ExecutionJob<'_>> {
        let request = ExecutionRequest::new(ExecutionMode::StateVector, 7);
        circuits
            .iter()
            .enumerate()
            .map(|(index, circuit)| ExecutionJob::new(JobId::new(index as u64), circuit, request))
            .collect()
    }

    #[test]
    fn qsim_parallel_results_match_sequential_execution_and_keep_input_order() {
        let circuits = [h_circuit(), h_circuit(), h_circuit(), h_circuit()];
        let jobs = jobs_for(&circuits);
        let backend = StateVectorBackend;
        let expected: Vec<_> = jobs
            .iter()
            .map(|job| backend.execute(job.circuit, job.request).unwrap())
            .collect();
        let actual = ParallelExecutor::new(3)
            .unwrap()
            .execute_qsim(&jobs, &backend, None)
            .unwrap();

        assert_eq!(actual.len(), expected.len());
        for (index, result) in actual.iter().enumerate() {
            assert_eq!(result.id, JobId::new(index as u64));
            match &result.outcome {
                JobOutcome::Completed(Ok(output)) => assert_eq!(output, &expected[index]),
                other => panic!("job {index} did not complete successfully: {other:?}"),
            }
        }
    }

    #[test]
    fn one_job_error_does_not_discard_other_results() {
        let valid = h_circuit();
        let mut invalid = Circuit::new(1);
        invalid
            .operations
            .push(Operation::Gate(GateOperation::new(Gate::X, vec![1])));
        let circuits = [valid, invalid, h_circuit()];
        let jobs = jobs_for(&circuits);
        let results = ParallelExecutor::new(2)
            .unwrap()
            .execute_qsim(&jobs, &StateVectorBackend, None)
            .unwrap();

        assert!(matches!(results[0].outcome, JobOutcome::Completed(Ok(_))));
        assert!(matches!(results[1].outcome, JobOutcome::Completed(Err(_))));
        assert!(matches!(results[2].outcome, JobOutcome::Completed(Ok(_))));
    }

    #[test]
    fn cancellation_before_dispatch_marks_all_jobs_cancelled() {
        let circuits = [h_circuit(), h_circuit()];
        let jobs = jobs_for(&circuits);
        let cancellation = CancellationToken::new();
        cancellation.cancel();
        let results = ParallelExecutor::new(2)
            .unwrap()
            .execute_qsim(&jobs, &StateVectorBackend, Some(&cancellation))
            .unwrap();
        assert!(results
            .iter()
            .all(|result| matches!(result.outcome, JobOutcome::Cancelled)));
    }

    #[test]
    fn duplicate_job_ids_are_rejected_before_execution() {
        let circuit = h_circuit();
        let request = ExecutionRequest::new(ExecutionMode::StateVector, 0);
        let jobs = [
            ExecutionJob::new(JobId::new(9), &circuit, request),
            ExecutionJob::new(JobId::new(9), &circuit, request),
        ];
        let error = ParallelExecutor::new(2)
            .unwrap()
            .execute_qsim(&jobs, &StateVectorBackend, None)
            .unwrap_err();
        assert_eq!(error, ParallelError::DuplicateJobId(9));
    }

    #[test]
    fn worker_count_is_bounded_and_panics_are_isolated() {
        let circuits = [h_circuit(), h_circuit(), h_circuit(), h_circuit()];
        let jobs = jobs_for(&circuits);
        let active = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let executor = ParallelExecutor::new(2).unwrap();
        let results = executor
            .execute_with(&jobs, None, |_, _| {
                let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                thread::sleep(Duration::from_millis(5));
                active.fetch_sub(1, Ordering::SeqCst);
                Ok::<_, ()>(())
            })
            .unwrap();
        let observed_peak = peak.load(Ordering::SeqCst);
        assert!(observed_peak <= 2);
        assert!(
            observed_peak >= 2,
            "expected at least two jobs to overlap"
        );
        assert!(results
            .iter()
            .all(|result| matches!(result.outcome, JobOutcome::Completed(Ok(())))));

        let panic_results = executor
            .execute_with(&jobs, None, |_, _| {
                panic!("isolated worker panic");
                #[allow(unreachable_code)]
                Ok::<(), ()>(())
            })
            .unwrap();
        assert!(panic_results
            .iter()
            .all(|result| result.outcome == JobOutcome::Panicked));
    }

    #[test]
    fn rejects_zero_parallelism() {
        assert!(matches!(
            ParallelExecutor::new(0),
            Err(ParallelError::ZeroParallelism)
        ));
    }
}
