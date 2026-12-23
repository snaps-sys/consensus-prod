use crate::broker::BrokerError;
use crate::broker::callback::{CallbackError, CallbackEvent, VisionCallback};
use crate::broker::cut::CutTable;
use crate::broker::input::{INPUT_DTYPE, INPUT_SHAPE, load_photo};
use crate::broker::pool::WorkerPool;
use crate::consensus::{Raft, StateMachineStore, TypeConfig};
use crate::id::{IncidentId, JobId};
use crate::inference::{ValidatedInferResponse, v1};
use crate::state::{JobPhase, Log, Shell};
use crate::types::command::{AckCallback, ClaimJob, CompleteJob, FailJob};
use crate::types::entry::{KCut, LeaseToken, Workers};
use crate::types::outcome::{Failure, InferenceResult, Outcome, Reply};
use futures_util::FutureExt;
use openraft::async_runtime::WatchReceiver;
use openraft::errors::RaftError;
use openraft::raft::ClientWriteResponse;
use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::future::pending;
use std::num::NonZeroU16;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, sleep, sleep_until};
use tokio_util::sync::CancellationToken;

const P_FAIL_ALPHA: f64 = 0.2;
const P_FAIL_MIN: f64 = 0.01;
const P_FAIL_MAX: f64 = 0.99;
const MAX_HEALTH_CACHE_TTL: Duration = Duration::from_millis(500);

type HealthSnapshot = Option<(Instant, Arc<[NonZeroU16]>)>;

fn validate_config(config: &BrokerConfig) -> Result<(), BrokerError> {
    if config.max_attempts == 0
        || config.max_concurrent_jobs == 0
        || config.retry_delay.is_zero()
        || config.callback_retry_delay.is_zero()
        || config.callback_max_retry_delay < config.callback_retry_delay
    {
        return Err(BrokerError::InvalidConfig);
    }
    Ok(())
}

fn needs_work(phase: &JobPhase, current_term: u64) -> bool {
    match phase {
        JobPhase::Pending | JobPhase::AwaitingAck(_) => true,
        JobPhase::Leased { token, .. } => u64::from(token.term) < current_term,
        JobPhase::Done(_) | JobPhase::Failed(_) => false,
    }
}

fn next_callback_delay(current: Duration, max: Duration) -> Duration {
    current.saturating_mul(2).min(max)
}

/// leader broker configuration; worker estimates reset per leadership term.
#[derive(Debug, Clone)]
pub struct BrokerConfig {
    pub worker_timeout: Duration,
    pub health_timeout: Duration,
    pub max_attempts: usize,
    pub retry_delay: Duration,
    pub callback_retry_delay: Duration,
    pub callback_max_retry_delay: Duration,
    pub bandwidth_bytes_per_ms: f64,
    pub broker_ms: f64,
    pub initial_p_fail: f64,
    pub max_concurrent_jobs: usize,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            worker_timeout: Duration::from_secs(5),
            health_timeout: Duration::from_secs(1),
            max_attempts: 3,
            retry_delay: Duration::from_millis(250),
            callback_retry_delay: Duration::from_millis(250),
            callback_max_retry_delay: Duration::from_secs(5),
            bandwidth_bytes_per_ms: 100_000_000.0,
            broker_ms: 0.0,
            initial_p_fail: 0.05,
            max_concurrent_jobs: 16,
        }
    }
}

struct BrokerContext {
    raft: Raft,
    store: StateMachineStore,
    pool: WorkerPool,
    cuts: Arc<CutTable>,
    callback: Arc<dyn VisionCallback>,
    config: BrokerConfig,
    next_worker: AtomicUsize,
}

pub struct Broker {
    ctx: Arc<BrokerContext>,
}

impl Broker {
    /// # Errors
    /// returns an error for invalid configuration or cut-selection estimates.
    pub fn new(
        raft: Raft,
        store: StateMachineStore,
        pool: WorkerPool,
        cuts: CutTable,
        callback: Arc<dyn VisionCallback>,
        config: BrokerConfig,
    ) -> Result<Self, BrokerError> {
        validate_config(&config)?;
        cuts.select(
            config.bandwidth_bytes_per_ms,
            config.broker_ms,
            config.initial_p_fail,
        )
        .map_err(BrokerError::Cut)?;
        Ok(Self {
            ctx: Arc::new(BrokerContext {
                raft,
                store,
                pool,
                cuts: Arc::new(cuts),
                callback,
                config,
                next_worker: AtomicUsize::new(0),
            }),
        })
    }

    #[must_use]
    pub fn spawn(self, cancel: CancellationToken) -> JoinHandle<()> {
        tokio::spawn(self.run(cancel))
    }

    fn spawn_health_probe(
        &self,
        cancel: CancellationToken,
    ) -> (watch::Receiver<HealthSnapshot>, Arc<Notify>, JoinHandle<()>) {
        let (health_tx, health_rx) = watch::channel::<HealthSnapshot>(None);
        let probe_notify = Arc::new(Notify::new());
        let ctx = Arc::clone(&self.ctx);
        let notify = Arc::clone(&probe_notify);
        let probe_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = cancel.cancelled() => return,
                    () = notify.notified() => {}
                }
                let workers = tokio::select! {
                    () = cancel.cancelled() => return,
                    workers = ctx.pool.healthy_workers(ctx.config.health_timeout) => workers,
                };
                health_tx.send_replace(Some((Instant::now(), workers.into())));
            }
        });
        (health_rx, probe_notify, probe_task)
    }

    fn resolve_healthy(
        &self,
        cached_health: HealthSnapshot,
        now: Instant,
        probe_notify: &Notify,
    ) -> Option<Arc<[NonZeroU16]>> {
        if let Some((checked_at, workers)) = cached_health {
            let max_ttl = self.ctx.config.health_timeout.min(MAX_HEALTH_CACHE_TTL);
            let ttl = if workers.is_empty() {
                self.ctx.config.retry_delay.min(max_ttl)
            } else {
                max_ttl
            };
            if now.duration_since(checked_at) >= ttl {
                probe_notify.notify_one();
                // Wait for the fresh probe when the stale cache was empty so newly healthy
                // workers dispatch immediately instead of waiting another retry_delay.
                if workers.is_empty() {
                    return None;
                }
            }
            Some(workers)
        } else {
            probe_notify.notify_one();
            None
        }
    }

    pub async fn run(self, cancel: CancellationToken) {
        let mut applied = self.ctx.store.subscribe();
        let mut metrics = self.ctx.raft.metrics();
        let (mut health_rx, probe_notify, probe_task) = self.spawn_health_probe(cancel.clone());
        let mut tasks: JoinSet<(JobId, DriverReport)> = JoinSet::new();
        let mut in_flight: HashSet<JobId> = HashSet::new();
        let mut inference_in_flight: HashSet<JobId> = HashSet::new();
        let mut retry_at: HashMap<JobId, Instant> = HashMap::new();
        let mut p_fail = self.ctx.config.initial_p_fail;
        let mut active_term: Option<u64> = None;
        let mut active_leader: Option<u64> = None;

        loop {
            let (leader, current_leader, current_term) = {
                let snapshot = metrics.borrow_watched();
                (
                    snapshot.state.is_leader().then_some(snapshot.current_term),
                    snapshot.current_leader,
                    snapshot.current_term,
                )
            };
            if active_leader != current_leader {
                crate::trace::leader_change(current_term, current_leader);
                active_leader = current_leader;
            }
            if active_term != leader {
                let role = if leader.is_some() {
                    "leader"
                } else {
                    "follower"
                };
                crate::trace::role_change(leader.unwrap_or(current_term), role);
                tasks.abort_all();
                while tasks.join_next().await.is_some() {}
                in_flight.clear();
                inference_in_flight.clear();
                retry_at.clear();
                p_fail = self.ctx.config.initial_p_fail;
                active_term = leader;
            }

            if let Some(current_term) = leader {
                let cached_health = health_rx.borrow().clone();
                self.schedule(
                    &mut tasks,
                    &mut in_flight,
                    &mut inference_in_flight,
                    &mut retry_at,
                    current_term,
                    p_fail,
                    cached_health,
                    &probe_notify,
                );
            }

            let next_retry = retry_at.values().copied().min();
            tokio::select! {
                () = cancel.cancelled() => break,
                changed = applied.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
                changed = metrics.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
                changed = health_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
                joined = tasks.join_next(), if !tasks.is_empty() => {
                    if let Some(Ok((job_id, report))) = joined {
                        record_job_report(
                            job_id,
                            &report,
                            &mut in_flight,
                            &mut inference_in_flight,
                            &mut retry_at,
                            &mut p_fail,
                            self.ctx.config.retry_delay,
                        );
                    }
                }
                () = async move {
                    match next_retry {
                        Some(at) => sleep_until(at).await,
                        None => pending::<()>().await,
                    }
                }, if next_retry.is_some() => {}
            }
        }
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
        probe_task.abort();
        let _ = probe_task.await;
    }

    #[allow(clippy::too_many_arguments)]
    fn schedule(
        &self,
        tasks: &mut JoinSet<(JobId, DriverReport)>,
        in_flight: &mut HashSet<JobId>,
        inference_in_flight: &mut HashSet<JobId>,
        retry_at: &mut HashMap<JobId, Instant>,
        current_term: u64,
        p_fail: f64,
        cached_health: HealthSnapshot,
        probe_notify: &Notify,
    ) {
        let now = Instant::now();
        let Ok(due) = self.ctx.store.with_state(|state| {
            retry_at.retain(|job_id, _| {
                state
                    .get(job_id)
                    .is_some_and(|shell| needs_work(shell.phase(), current_term))
            });
            let mut due = Vec::new();
            for (job_id, shell) in state.jobs() {
                if !needs_work(shell.phase(), current_term) || in_flight.contains(job_id) {
                    continue;
                }
                if retry_at.get(job_id).is_some_and(|at| *at > now) {
                    continue;
                }
                due.push((job_id.clone(), shell.clone()));
            }
            due
        }) else {
            return;
        };
        if due.is_empty() {
            return;
        }
        let selection = SelectionParams {
            bandwidth_bytes_per_ms: self.ctx.config.bandwidth_bytes_per_ms,
            broker_ms: self.ctx.config.broker_ms,
            p_fail,
        };
        let mut inference_slots = self
            .ctx
            .config
            .max_concurrent_jobs
            .saturating_sub(inference_in_flight.len());
        let needs_inference = inference_slots > 0
            && due
                .iter()
                .any(|(_, shell)| !matches!(shell.phase(), JobPhase::AwaitingAck(_)));
        let healthy = needs_inference
            .then(|| self.resolve_healthy(cached_health, now, probe_notify))
            .flatten();
        for (job_id, shell) in due {
            let job_healthy = if matches!(shell.phase(), JobPhase::AwaitingAck(_)) {
                retry_at.remove(&job_id);
                Arc::from(Vec::<NonZeroU16>::new())
            } else {
                if inference_slots == 0 {
                    continue;
                }
                let Some(workers) = healthy.as_ref() else {
                    // Wait for the background health probe to publish its first result.
                    continue;
                };
                retry_at.remove(&job_id);
                if workers.is_empty() {
                    retry_at.insert(job_id, Instant::now() + self.ctx.config.retry_delay);
                    continue;
                }
                inference_slots -= 1;
                inference_in_flight.insert(job_id.clone());
                Arc::clone(workers)
            };
            let ctx = Arc::clone(&self.ctx);
            in_flight.insert(job_id.clone());
            tasks.spawn(async move {
                let job_id_for_log = job_id.clone();
                let report = AssertUnwindSafe(run_job(
                    ctx,
                    job_id.clone(),
                    shell,
                    current_term,
                    selection,
                    job_healthy,
                ))
                .catch_unwind()
                .await
                .unwrap_or_else(|payload| {
                    eprintln!(
                        "broker task panicked for job {}: {}",
                        job_id_for_log.get(),
                        panic_message(payload.as_ref())
                    );
                    DriverReport::transient(Vec::new())
                });
                (job_id, report)
            });
        }
    }
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "non-string panic payload".to_owned()
    }
}

fn record_job_report(
    job_id: JobId,
    report: &DriverReport,
    in_flight: &mut HashSet<JobId>,
    inference_in_flight: &mut HashSet<JobId>,
    retry_at: &mut HashMap<JobId, Instant>,
    p_fail: &mut f64,
    retry_delay: Duration,
) {
    in_flight.remove(&job_id);
    inference_in_flight.remove(&job_id);
    if !report.outcomes.is_empty() {
        let prev_p_fail = *p_fail;
        let failures = report.outcomes.iter().filter(|&&f| f).count();
        for failed in &report.outcomes {
            let sample = if *failed { 1.0 } else { 0.0 };
            *p_fail = (*p_fail + P_FAIL_ALPHA * (sample - *p_fail)).clamp(P_FAIL_MIN, P_FAIL_MAX);
        }
        crate::trace::p_fail_update(
            job_id.get(),
            prev_p_fail,
            *p_fail,
            report.outcomes.len(),
            failures,
        );
    }
    if report.retry {
        retry_at.insert(job_id, Instant::now() + retry_delay);
    } else {
        retry_at.remove(&job_id);
    }
}

#[derive(Clone, Copy)]
struct SelectionParams {
    bandwidth_bytes_per_ms: f64,
    broker_ms: f64,
    p_fail: f64,
}

struct DriverReport {
    retry: bool,
    outcomes: Vec<bool>,
}

impl DriverReport {
    fn transient(outcomes: Vec<bool>) -> Self {
        Self {
            retry: true,
            outcomes,
        }
    }

    fn finished(outcomes: Vec<bool>) -> Self {
        Self {
            retry: false,
            outcomes,
        }
    }
}

async fn run_job(
    ctx: Arc<BrokerContext>,
    job_id: JobId,
    shell: Shell,
    current_term: u64,
    selection: SelectionParams,
    healthy: Arc<[NonZeroU16]>,
) -> DriverReport {
    match shell.phase().clone() {
        JobPhase::Pending => {
            run_inference_job(ctx, job_id, shell, None, current_term, selection, healthy).await
        }
        JobPhase::Leased { token, .. } if u64::from(token.term) < current_term => {
            run_inference_job(
                ctx,
                job_id,
                shell,
                Some(token),
                current_term,
                selection,
                healthy,
            )
            .await
        }
        JobPhase::AwaitingAck(outcome) => run_callback_job(ctx, job_id, shell, outcome).await,
        JobPhase::Leased { .. } | JobPhase::Done(_) | JobPhase::Failed(_) => {
            DriverReport::finished(Vec::new())
        }
    }
}

async fn run_inference_job(
    ctx: Arc<BrokerContext>,
    job_id: JobId,
    shell: Shell,
    expected_token: Option<LeaseToken>,
    current_term: u64,
    selection: SelectionParams,
    healthy: Arc<[NonZeroU16]>,
) -> DriverReport {
    let mut outcomes = Vec::new();
    let offset = ctx.next_worker.fetch_add(1, Ordering::Relaxed);
    let Some((cut, workers, first, second)) =
        choose_plan(&ctx.cuts, healthy.as_ref(), selection, offset)
    else {
        return DriverReport::transient(outcomes);
    };
    let cut_k = KCut::new(u64::from(cut));
    let Ok(claim) = ClaimJob::new(job_id.clone(), expected_token, workers, cut_k) else {
        return DriverReport::transient(outcomes);
    };
    let Some(token) = claim_job(&ctx, &job_id, claim, workers, cut_k, current_term).await else {
        return DriverReport::finished(outcomes);
    };
    crate::trace::claim_job(job_id.get(), u64::from(cut), selection.p_fail);
    let payload = match load_photo_with_retry(&ctx, &job_id, shell.path()).await {
        Ok(payload) => payload,
        Err(failure) => {
            return finish_job(&ctx, job_id, token, Outcome::Failure(failure), outcomes).await;
        }
    };
    let outcome = run_inference(
        &ctx,
        job_id.get(),
        &shell,
        cut,
        healthy.as_ref(),
        first,
        second,
        payload,
        &mut outcomes,
    )
    .await;
    let outcome = match outcome {
        Ok(result) => Outcome::Success(result),
        Err(failure) => Outcome::Failure(failure),
    };
    finish_job(&ctx, job_id, token, outcome, outcomes).await
}

async fn load_photo_with_retry(
    ctx: &BrokerContext,
    job_id: &JobId,
    path: &Path,
) -> Result<Vec<u8>, Failure> {
    for attempt in 0..ctx.config.max_attempts {
        match load_photo(path).await {
            Ok(payload) => return Ok(payload),
            Err(error) if error.is_retryable() => {
                eprintln!(
                    "transient photo load error for {} (attempt {}/{}): {error}",
                    job_id.get(),
                    attempt + 1,
                    ctx.config.max_attempts
                );
                if attempt + 1 < ctx.config.max_attempts {
                    sleep(ctx.config.retry_delay).await;
                }
            }
            Err(_) => return Err(Failure::BadPath),
        }
    }
    Err(Failure::RetryExhausted)
}

fn choose_plan(
    cuts: &CutTable,
    healthy: &[NonZeroU16],
    selection: SelectionParams,
    offset: usize,
) -> Option<(u32, Workers, NonZeroU16, Option<NonZeroU16>)> {
    if healthy.is_empty() {
        return None;
    }
    let first_idx = offset % healthy.len();
    let first = healthy[first_idx];
    if healthy.len() == 1 {
        return Some((0, Workers::new(Some(first), None), first, None));
    }
    let cut = cuts
        .select(
            selection.bandwidth_bytes_per_ms,
            selection.broker_ms,
            selection.p_fail,
        )
        .ok()?;
    if cut == 0 {
        Some((0, Workers::new(Some(first), None), first, None))
    } else {
        let second = healthy[(first_idx + 1) % healthy.len()];
        Some((
            cut,
            Workers::new(Some(first), Some(second)),
            first,
            Some(second),
        ))
    }
}

async fn claim_job(
    ctx: &BrokerContext,
    job_id: &JobId,
    claim: ClaimJob,
    workers: Workers,
    cut_k: KCut,
    current_term: u64,
) -> Option<LeaseToken> {
    let log = Log::ClaimJob(claim);
    let mut last_err: Option<String> = None;
    loop {
        if !ctx.raft.is_leader() {
            return None;
        }
        match ctx.raft.client_write(log.clone()).await {
            Ok(response) => {
                if matches!(response.data, Some(Ok(Reply::Transitioned))) {
                    return LeaseToken::try_from(response.log_id).ok();
                }
                return recover_lease(ctx, job_id, current_term, workers, cut_k);
            }
            Err(RaftError::Fatal(error)) => {
                eprintln!("claim_job fatal raft error for {}: {error}", job_id.get());
                return None;
            }
            Err(error) => {
                let message = error.to_string();
                if last_err.as_deref() != Some(message.as_str()) {
                    eprintln!("claim_job write failed for {}: {message}", job_id.get());
                    last_err = Some(message);
                }
            }
        }
        if let Some(token) = recover_lease(ctx, job_id, current_term, workers, cut_k) {
            return Some(token);
        }
        if !ctx.raft.is_leader() {
            return None;
        }
        sleep(ctx.config.retry_delay).await;
    }
}

fn recover_lease(
    ctx: &BrokerContext,
    job_id: &JobId,
    current_term: u64,
    workers: Workers,
    cut_k: KCut,
) -> Option<LeaseToken> {
    let shell = ctx.store.job(job_id).ok()??;
    match shell.phase() {
        JobPhase::Leased {
            token,
            workers: stored_workers,
            cut_k: stored_cut,
        } if u64::from(token.term) == current_term
            && *stored_workers == workers
            && *stored_cut == cut_k =>
        {
            Some(*token)
        }
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_inference(
    ctx: &BrokerContext,
    job_id: &str,
    shell: &Shell,
    cut: u32,
    healthy: &[NonZeroU16],
    first: NonZeroU16,
    second: Option<NonZeroU16>,
    payload: Vec<u8>,
    outcomes: &mut Vec<bool>,
) -> Result<InferenceResult, Failure> {
    let request_id = u64::from(shell.request_id().get());
    if cut == 0 {
        let request = v1::InferRequest {
            request_id,
            cut: 0,
            shape: INPUT_SHAPE.to_vec(),
            dtype: INPUT_DTYPE,
            payload,
            part: v1::Part::First as i32,
        };
        let (response, _) =
            infer_part(ctx, job_id, "full", healthy, first, None, request, outcomes).await?;
        return response.result.ok_or(Failure::InternalError);
    }

    let first_request = v1::InferRequest {
        request_id,
        cut,
        shape: INPUT_SHAPE.to_vec(),
        dtype: INPUT_DTYPE,
        payload,
        part: v1::Part::First as i32,
    };
    let (activation, first_worker) = infer_part(
        ctx,
        job_id,
        "first",
        healthy,
        first,
        None,
        first_request,
        outcomes,
    )
    .await?;
    let preferred_second = match second {
        Some(second) if second != first_worker => second,
        _ => healthy
            .iter()
            .copied()
            .find(|&worker| worker != first_worker)
            .ok_or(Failure::RetryExhausted)?,
    };
    let second_request = v1::InferRequest {
        request_id,
        cut,
        shape: activation.response.shape,
        dtype: activation.response.dtype,
        payload: activation.response.payload,
        part: v1::Part::Second as i32,
    };
    let (response, _) = infer_part(
        ctx,
        job_id,
        "second",
        healthy,
        preferred_second,
        Some(first_worker),
        second_request,
        outcomes,
    )
    .await?;
    response.result.ok_or(Failure::InternalError)
}

#[allow(clippy::too_many_arguments)]
async fn infer_part(
    ctx: &BrokerContext,
    job_id: &str,
    part: &str,
    healthy: &[NonZeroU16],
    preferred: NonZeroU16,
    excluded: Option<NonZeroU16>,
    request: v1::InferRequest,
    outcomes: &mut Vec<bool>,
) -> Result<(ValidatedInferResponse, NonZeroU16), Failure> {
    let mut order = Vec::with_capacity(healthy.len());
    if excluded != Some(preferred) {
        order.push(preferred);
    }
    order.extend(
        healthy
            .iter()
            .copied()
            .filter(|&worker| Some(worker) != excluded && worker != preferred),
    );
    if order.is_empty() {
        return Err(Failure::RetryExhausted);
    }
    let payload_len = request.payload.len();
    let mut pending_request = Some(request);
    for attempt in 0..ctx.config.max_attempts {
        let worker = order[attempt % order.len()];
        let Some(client) = ctx.pool.client(worker) else {
            outcomes.push(true);
            return Err(Failure::InternalError);
        };
        let is_last = attempt + 1 >= ctx.config.max_attempts;
        let current_request = if is_last {
            pending_request.take()
        } else {
            pending_request.clone()
        };
        let Some(current_request) = current_request else {
            outcomes.push(true);
            return Err(Failure::InternalError);
        };
        let started = Instant::now();
        let result = client
            .infer(current_request, ctx.config.worker_timeout)
            .await;
        let elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        match result {
            Ok(response) => {
                outcomes.push(false);
                let compute_us = response.response.compute_us;
                let transfer_us = elapsed_us.saturating_sub(compute_us);
                crate::trace::attempt(
                    job_id,
                    worker.get(),
                    part,
                    "ok",
                    payload_len,
                    transfer_us,
                    compute_us,
                );
                return Ok((response, worker));
            }
            Err(error) => {
                outcomes.push(true);
                crate::trace::attempt(
                    job_id,
                    worker.get(),
                    part,
                    "err",
                    payload_len,
                    elapsed_us,
                    0,
                );
                if let Some(failure) = error.failure() {
                    return Err(failure);
                }
                // Back off only when cycling back to a worker already tried for this part.
                if !is_last && attempt + 1 >= order.len() {
                    sleep(ctx.config.retry_delay).await;
                }
            }
        }
    }
    Err(Failure::RetryExhausted)
}

async fn finish_job(
    ctx: &BrokerContext,
    job_id: JobId,
    token: LeaseToken,
    outcome: Outcome,
    outcomes: Vec<bool>,
) -> DriverReport {
    let job_id_str = job_id.get().to_owned();
    let (log, trace_outcome, trace_reason) = match outcome {
        Outcome::Success(result) => (
            Log::CompleteJob(CompleteJob::new(job_id, token, result)),
            "complete",
            None,
        ),
        Outcome::Failure(failure) => {
            let reason = failure.to_string();
            (
                Log::FailJob(FailJob::new(job_id, token, failure)),
                "fail",
                Some(reason),
            )
        }
    };
    let Some(response) = write_committed(ctx, log).await else {
        return DriverReport::transient(outcomes);
    };
    match response.data {
        Some(Ok(Reply::Transitioned | Reply::Duplicate | Reply::Created)) => {
            crate::trace::job_finished(&job_id_str, trace_outcome, trace_reason.as_deref());
            DriverReport::finished(outcomes)
        }
        Some(Err(apply_error)) => {
            eprintln!("commit rejected for job {job_id_str}: {apply_error}");
            DriverReport::finished(outcomes)
        }
        None => DriverReport::transient(outcomes),
    }
}

async fn run_callback_job(
    ctx: Arc<BrokerContext>,
    job_id: JobId,
    shell: Shell,
    outcome: Outcome,
) -> DriverReport {
    deliver_and_ack(
        &ctx,
        job_id,
        shell.incident_id().clone(),
        outcome,
        Vec::new(),
    )
    .await
}

async fn deliver_and_ack(
    ctx: &BrokerContext,
    job_id: JobId,
    incident_id: IncidentId,
    outcome: Outcome,
    outcomes: Vec<bool>,
) -> DriverReport {
    let event = CallbackEvent {
        incident_id,
        job_id: job_id.clone(),
        outcome,
    };
    let mut delay = ctx.config.callback_retry_delay;
    let max_delay = ctx.config.callback_max_retry_delay;
    let mut permanent_reported = false;
    loop {
        match ctx.callback.deliver(event.clone()).await {
            Ok(()) => {
                crate::trace::callback(event.job_id.get(), event.incident_id.get(), "ok", None);
                break;
            }
            Err(CallbackError::Permanent(reason)) => {
                crate::trace::callback(
                    event.job_id.get(),
                    event.incident_id.get(),
                    "permanent",
                    Some(&reason),
                );
                if !permanent_reported {
                    eprintln!(
                        "callback permanently failed for job {}: {reason}",
                        job_id.get()
                    );
                    permanent_reported = true;
                }
            }
            Err(CallbackError::Transient(reason)) => {
                crate::trace::callback(
                    event.job_id.get(),
                    event.incident_id.get(),
                    "transient",
                    Some(&reason),
                );
            }
        }
        sleep(delay).await;
        delay = next_callback_delay(delay, max_delay);
    }
    let Some(response) = write_committed(ctx, Log::AckCallback(AckCallback::new(job_id))).await
    else {
        return DriverReport::transient(outcomes);
    };
    match response.data {
        Some(Ok(_) | Err(_)) => DriverReport::finished(outcomes),
        None => DriverReport::transient(outcomes),
    }
}

async fn write_committed(ctx: &BrokerContext, log: Log) -> Option<ClientWriteResponse<TypeConfig>> {
    let job_id = log.job_id().get().to_owned();
    let kind = log.kind();
    let mut last_err: Option<String> = None;
    loop {
        if !ctx.raft.is_leader() {
            return None;
        }
        match ctx.raft.client_write(log.clone()).await {
            Ok(response) => return Some(response),
            Err(RaftError::Fatal(error)) => {
                eprintln!("{kind} fatal raft error for {job_id}: {error}");
                return None;
            }
            Err(error) => {
                let message = error.to_string();
                if last_err.as_deref() != Some(message.as_str()) {
                    eprintln!("{kind} write failed for {job_id}: {message}");
                    last_err = Some(message);
                }
            }
        }
        if !ctx.raft.is_leader() {
            return None;
        }
        sleep(ctx.config.retry_delay).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::{LogIndex, Term};
    use crate::types::entry::EntryContext;

    fn leased_phase(term: u64) -> JobPhase {
        let token = LeaseToken::from(EntryContext::new(
            Term::try_from(term).expect("term"),
            LogIndex::try_from(1).expect("log index"),
        ));
        JobPhase::Leased {
            token,
            workers: Workers::new(None, None),
            cut_k: KCut::new(0),
        }
    }

    #[test]
    fn needs_work_matches_phase_and_term() {
        let awaiting = JobPhase::AwaitingAck(Outcome::Failure(Failure::RetryExhausted));
        let done = JobPhase::Done(InferenceResult::new(true, 90).expect("result"));
        let failed = JobPhase::Failed(Failure::BadPath);

        assert!(needs_work(&JobPhase::Pending, 2));
        assert!(needs_work(&leased_phase(1), 2));
        assert!(!needs_work(&leased_phase(2), 2));
        assert!(!needs_work(&leased_phase(3), 2));
        assert!(needs_work(&awaiting, 2));
        assert!(!needs_work(&done, 2));
        assert!(!needs_work(&failed, 2));
    }

    #[test]
    fn callback_delay_doubles_and_clamps() {
        let max = Duration::from_millis(40);
        assert_eq!(
            next_callback_delay(Duration::from_millis(10), max),
            Duration::from_millis(20)
        );
        assert_eq!(
            next_callback_delay(Duration::from_millis(20), max),
            Duration::from_millis(40)
        );
        assert_eq!(
            next_callback_delay(Duration::from_millis(40), max),
            Duration::from_millis(40)
        );
        assert_eq!(
            next_callback_delay(Duration::from_millis(30), max),
            Duration::from_millis(40)
        );
    }

    #[test]
    fn config_validation_rejects_bad_limits() {
        let valid = BrokerConfig::default();
        assert!(validate_config(&valid).is_ok());
        assert_eq!(
            validate_config(&BrokerConfig {
                max_concurrent_jobs: 0,
                ..valid.clone()
            }),
            Err(BrokerError::InvalidConfig)
        );
        assert_eq!(
            validate_config(&BrokerConfig {
                callback_retry_delay: Duration::from_millis(50),
                callback_max_retry_delay: Duration::from_millis(49),
                ..valid.clone()
            }),
            Err(BrokerError::InvalidConfig)
        );
        assert_eq!(
            validate_config(&BrokerConfig {
                max_attempts: 0,
                ..valid.clone()
            }),
            Err(BrokerError::InvalidConfig)
        );
    }

    #[test]
    fn choose_plan_rotates_workers_round_robin() {
        let table = CutTable::parse_csv(
            "k,t_first_ms,t_second_ms,t_total_ms,d_bytes\n\
             0,0.0,1.6,1.6,600000\n\
             1,0.5,1.0,1.5,100000\n",
        )
        .expect("cut table");
        let selection = SelectionParams {
            bandwidth_bytes_per_ms: 100_000_000.0,
            broker_ms: 0.0,
            p_fail: 0.05,
        };
        let w1 = NonZeroU16::new(1).expect("w1");
        let w2 = NonZeroU16::new(2).expect("w2");
        let w3 = NonZeroU16::new(3).expect("w3");
        let healthy = [w1, w2, w3];

        let (_, _, f0, s0) = choose_plan(&table, &healthy, selection, 0).expect("plan 0");
        let (_, _, f1, s1) = choose_plan(&table, &healthy, selection, 1).expect("plan 1");
        let (_, _, f2, s2) = choose_plan(&table, &healthy, selection, 2).expect("plan 2");
        assert_eq!((f0, s0), (w1, Some(w2)));
        assert_eq!((f1, s1), (w2, Some(w3)));
        assert_eq!((f2, s2), (w3, Some(w1)));
        assert!(choose_plan(&table, &[], selection, 0).is_none());
    }

    #[test]
    fn panic_message_extracts_str_and_string_payloads() {
        assert_eq!(panic_message(&"boom"), "boom");
        assert_eq!(panic_message(&String::from("owned boom")), "owned boom");
        assert_eq!(panic_message(&42u32), "non-string panic payload");
    }
}
