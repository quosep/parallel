use quantulate_x_parallel::{ExecutionJob, JobId, JobOutcome, ParallelExecutor};
use quantulate_x_qci::{Circuit, Gate, GateOperation, Operation};
use quantulate_x_qsim::{ExecutionMode, ExecutionRequest, StateVectorBackend};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let circuits: Vec<Circuit> = (1..=8)
        .map(|qubits| {
            let mut circuit = Circuit::new(qubits);
            for qubit in 0..qubits {
                circuit
                    .operations
                    .push(Operation::Gate(GateOperation::new(Gate::H, vec![qubit])));
            }
            circuit
        })
        .collect();

    let jobs: Vec<_> = circuits
        .iter()
        .enumerate()
        .map(|(index, circuit)| {
            ExecutionJob::new(
                JobId::new(index as u64),
                circuit,
                ExecutionRequest::new(ExecutionMode::StateVector, 0),
            )
        })
        .collect();

    let executor = ParallelExecutor::with_available_parallelism()?;
    let results = executor.execute_qsim(&jobs, &StateVectorBackend, None)?;

    for result in results {
        match result.outcome {
            JobOutcome::Completed(Ok(output)) => {
                println!("job={} completed: {:?}", result.id.get(), output)
            }
            JobOutcome::Completed(Err(error)) => {
                eprintln!("job={} failed: {error}", result.id.get())
            }
            JobOutcome::Panicked => eprintln!("job={} panicked", result.id.get()),
            JobOutcome::Cancelled => eprintln!("job={} cancelled", result.id.get()),
        }
    }
    Ok(())
}
