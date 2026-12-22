use crate::consensus::{Raft, StateMachineStore};
use crate::coordinator::v1::coordinator_server::Coordinator;
use crate::coordinator::v1::{GetJobRequest, GetJobResponse, SubmitJobRequest, SubmitJobResponse};
use crate::id::{IncidentId, JobId};
use crate::state::{JobPhase, Log};
use crate::types::command::SubmitJob;
use crate::types::outcome::Outcome;
use openraft::async_runtime::WatchReceiver;
use openraft::errors::{ClientWriteError, RaftError};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tonic::{Request, Response, Status};

pub struct CoordinatorService {
    raft: Raft,
    store: StateMachineStore,
    coordinator_peers: Arc<HashMap<u64, String>>,
}

impl CoordinatorService {
    #[must_use]
    pub fn new(
        raft: Raft,
        store: StateMachineStore,
        coordinator_peers: Arc<HashMap<u64, String>>,
    ) -> Self {
        Self {
            raft,
            store,
            coordinator_peers,
        }
    }

    fn leader_hint_for(&self, leader: Option<u64>) -> String {
        leader
            .and_then(|node_id| self.coordinator_peers.get(&node_id).cloned())
            .or_else(|| leader.map(|node_id| node_id.to_string()))
            .unwrap_or_default()
    }
}

#[tonic::async_trait]
impl Coordinator for CoordinatorService {
    async fn submit_job(
        &self,
        request: Request<SubmitJobRequest>,
    ) -> Result<Response<SubmitJobResponse>, Status> {
        let request = request.into_inner();
        let metrics = self.raft.metrics().borrow_watched().clone();
        if let Err(fatal) = metrics.running_state {
            return Err(Status::unavailable(fatal.to_string()));
        }
        if !metrics.state.is_leader() {
            return Ok(Response::new(SubmitJobResponse {
                accepted: false,
                leader_hint: self.leader_hint_for(metrics.current_leader),
            }));
        }
        let job_id =
            JobId::new(request.job_id).ok_or_else(|| Status::invalid_argument("job_id"))?;
        let incident_id = IncidentId::new(request.incident_id)
            .ok_or_else(|| Status::invalid_argument("incident_id"))?;
        let photo_path = PathBuf::from(request.photo_path);
        // shortcut: wire contract has no payload_hash; key dedup on incident_id + photo_path
        let payload_hash = format!("{}:{}", incident_id.get(), photo_path.display());
        let trace_id = (!request.trace_id.is_empty()).then_some(request.trace_id);
        let command = SubmitJob::new(job_id, incident_id, payload_hash, photo_path)
            .map_err(|error| Status::invalid_argument(error.to_string()))?
            .with_trace_id(trace_id);
        match self.raft.client_write(Log::SubmitJob(command)).await {
            Ok(response) => match response.data {
                Some(Ok(_)) => Ok(Response::new(SubmitJobResponse {
                    accepted: true,
                    leader_hint: String::new(),
                })),
                Some(Err(error)) => Err(Status::failed_precondition(error.to_string())),
                None => Err(Status::internal("missing apply response")),
            },
            Err(RaftError::APIError(
                ClientWriteError::ForwardToLeader(forward)
                | ClientWriteError::LogEntryDiscarded(forward),
            )) => Ok(Response::new(SubmitJobResponse {
                accepted: false,
                leader_hint: self.leader_hint_for(forward.leader_id),
            })),
            Err(RaftError::APIError(error)) => Err(Status::failed_precondition(error.to_string())),
            Err(RaftError::Fatal(error)) => {
                eprintln!("submit_job fatal raft error: {error}");
                Err(Status::unavailable(error.to_string()))
            }
        }
    }

    async fn get_job(
        &self,
        request: Request<GetJobRequest>,
    ) -> Result<Response<GetJobResponse>, Status> {
        let job_id = JobId::new(request.into_inner().job_id)
            .ok_or_else(|| Status::invalid_argument("job_id"))?;
        let shell = self
            .store
            .job(&job_id)
            .map_err(|error| Status::internal(error.to_string()))?
            .ok_or_else(|| Status::not_found("job not found"))?;
        let request_id = u64::from(shell.request_id().get());
        let cut_layer = shell.cut_k().map_or(0, |cut| cut.layer);
        let cut_k =
            u32::try_from(cut_layer).map_err(|_| Status::internal("cut id out of range"))?;
        let mut response = GetJobResponse {
            state: String::new(),
            label: false,
            confidence: 0,
            cut_k,
            request_id,
            failure_reason: String::new(),
        };
        match shell.phase() {
            JobPhase::Pending => response.state = "PENDING".into(),
            JobPhase::Leased { .. } => response.state = "LEASED".into(),
            JobPhase::AwaitingAck(outcome) => {
                response.state = "AWAITING_ACK".into();
                match outcome {
                    Outcome::Success(result) => {
                        response.label = result.label();
                        response.confidence = u32::from(result.confidence());
                    }
                    Outcome::Failure(failure) => response.failure_reason = failure.to_string(),
                }
            }
            JobPhase::Done(result) => {
                response.state = "DONE".into();
                response.label = result.label();
                response.confidence = u32::from(result.confidence());
            }
            JobPhase::Failed(failure) => {
                response.state = "FAILED".into();
                response.failure_reason = failure.to_string();
            }
        }
        Ok(Response::new(response))
    }
}
