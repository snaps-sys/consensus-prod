# layer 2 design note

entry point for the layer 2 idea and boundaries.

architecture diagram: [ARCH.svg](ARCH.svg)

detail files:

- [paper mapping](layer-2-paper-mapping.md)
- [consensus core](layer-2-consensus-core.md)
- [leader broker](layer-2-leader-broker.md)

## system view

- client: `achtung-mobile` (Flutter). uploads incident photos with coordinates over REST; reads `/api/v1/pipeline` and `/api/v1/route`; should poll `vision_status`.
- layer 3: `achtung-backend` (FastAPI + SQLite + five plugins). writes photo into shared absolute `ACHTUNG_UPLOAD_DIR`; sets `vision_status = pending`; calls `coordinator.v1` over TCP gRPC with `SubmitJob{job_id, incident_id, photo_path, trace_id}`. receives `PATCH /api/v1/incidents/{id}/vision` for `tagged` and `failed`; patch is idempotent by `job_id` + result, updates `vision_label`, `vision_confidence`, `vision_status`, failure fields, and routing hazard penalty state. high-confidence tags write ttl-bounded edge penalties into road graph; low-confidence tags become route warnings. failure under the attempt cap resubmits a new job id with `vision_status = retrying`; terminal failure sets `vision_status = failed` and escalates to mobile.
- layer 2: `consensus-prod` (Rust, 3 nodes, openraft + tonic), one binary with two isolated roles.
  - consensus core on all 3 nodes. openraft replicates control-plane metadata only: `SubmitJob`, `ClaimJob`, `CompleteJob`, `AckCallback`, `FailJob` (`PruneJobs` deferred for v1). `RaftStateMachine::apply()` is non-blocking; state machine holds job map keyed by `job_id` with stored payload hash for dedup. append-only jsonl consensus trace is deferred as a `TODO` (not implemented).
  - leader broker on active leader only, outside `apply()`. watches committed job state via tokio watch; picks `Pending`, `Leased`, `AwaitingAck`; selects cut `k*` from `cuts.csv` + leader-local `p_fail` + configured bandwidth `B` (runtime `B` estimation is deferred/TODO) and holds it, calls Python workers over UDS gRPC; retries failed parts locally with same `request_id`; proposes `CompleteJob` or `FailJob`; runs async callback loop; `PruneJobs` deferred for v1.
- layer 1: Python PyTorch workers (`dl-split-inference` / `cv-disaster-vision`). pure gRPC UDS servers with `inference.v1` + `grpc.health.v1.Health`; stateless, zero Raft awareness, no Raft fields in `inference.proto`. one fixed `MobileNetV3-Large` binary classifier split into two parts; worker A runs `PART_FIRST` or full model; worker B runs `PART_SECOND` or full model. every worker loads full model in current phase, so any healthy worker runs either part.

split preserves two costs: raw images and activation tensors stay out of Raft log, keeping heartbeats running during inference and failover fast; pays explicit lease terms, idempotency, retry loops, activation copies, broker bookkeeping. later expansion stays within these boundaries: worker pool for placement/retry, then hybrid layout moving final layers to mobile for paper's device-edge layout; profiling, bandwidth measurement, cut selection carry that extension.

## wire boundaries

- `coordinator.v1`: TCP gRPC between `achtung` + Rust nodes. `SubmitJob` carries deterministic `job_id`, `incident_id`, shared absolute `photo_path`, optional `trace_id`. one model is fixed (`MobileNetV3-Large` binary classifier); no model selector. `GetJob` reads state (`PENDING | LEASED | AWAITING_ACK | DONE | FAILED`), binary `label`, `confidence` in 1..=100, `cut_k`, `request_id` (job's stored `SubmitJob` log index), and failure field (`failure_reason`). follower rejects write with `accepted = false` + `leader_hint`; client retries hint. W3C `traceparent` + otel tracing optional/deferred.
- `inference.v1`: UDS gRPC between Rust broker + Python workers; one unary `Infer` + standard health check; readiness `SERVING` after model load. request: `request_id` (uint64 nonzero, job's stored `SubmitJob` log index), `cut`, `part` (`FIRST`/`SECOND`), `shape`, `dtype`, `payload`; response: `request_id`, `shape`, `dtype`, `payload`; full-model (`cut = 0`) and second-part responses return binary `label` + `confidence` in 1..=100. failure mapping: `InvalidArgument` (bad shape/dtype/cut/zero `request_id`) -> `InvalidInput`; `DeadlineExceeded`, `Unavailable`, `Cancelled`, `Aborted`, `ResourceExhausted`, and `Unknown` are retryable; malformed responses and other status codes (for example `Internal`) -> `InternalError`. breaking schema changes bump `inference.v2`.
- callback: HTTP REST `PATCH /api/v1/incidents/{id}/vision` with `job_id`, `status` (`tagged`/`failed`), optional binary `label` + `confidence`, and on failure `failure_reason`; idempotent by `job_id` + result; owns vision state, retry decision, hazard penalty update.

## consensus trace

planned/`TODO` (not implemented): each node appends jsonl events `RoleChange`, `LeaderChange`, `TermAdvance`, `CommitAdvance`, peer RPC events, job lifecycle (`SubmitJob`, `ClaimJob`, `CompleteJob`, `AckCallback`, `FailJob`; `PruneJobs` if later added), cut selection, worker estimate updates, local retries, callback attempts. intended phase 3 live fault injection kills leader mid-inference, kills worker mid-part, partitions peers, throttles broker link bandwidth. leader kill after `ClaimJob` -> trace sequence term advance, leader change, new claim, completion, ack; timestamps kill/leader change/completion/ack give failover latency numbers.

## boundaries and open edges

- `SubmitJob` to follower returns `leader_hint`; backend redirect behavior needs one owner across `achtung` + Rust client.
- runtime worker bandwidth measurement is deferred as a `TODO`; current selection uses configured `bandwidth_bytes_per_ms`. `p_fail` alpha is a tuning parameter; `p_fail` lives in leader RAM and resets on leadership move. trace logging of estimates is deferred as a `TODO`; estimates describe leader's local UDS path.
- backend retry attempt cap + job retention horizon must agree; prune before retry horizon reruns inference.
- `cuts.csv` needs measured layer latencies before `k*` has real numbers. localhost UDS hides `D_(k-1) / B` unless experiment throttles `B`.
- confidence is an integer in 1..=100; calibration and backend threshold values still need tuning before hazard rules are fixed.
- right-sizing out of scope. later mobile last-layer split extends partition model with real phone link, phone latency profile, matching bandwidth state tracking.
- `PruneJobs` stays optional or a stretch goal
