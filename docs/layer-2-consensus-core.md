# layer 2 consensus core

part of [layer 2 design](layer-2-design.md).

## state

raft log = append-only commands. state machine = job map keyed by `job_id` + stored payload hash for dedup. job appears in several log entries; last applied command decides state. state changes only through committed commands. raft replicates entries to quorum, commits them, then every node applies them in log order.

visible states: `Pending`, `Leased { token, workers, cut_k }`, `AwaitingAck(Outcome)`, `Done(result)`, `Failed(failure)`. `Outcome` is `Success(result)` or `Failure(failure)`, where `Failure` is one of `BadPath`, `InvalidInput`, `InternalError`, or `RetryExhausted`. `result` is a binary `label` plus integer `confidence` in 1..=100. `AwaitingAck` means waiting callback delivery; its outcome decides which callback to send. `cut_k` is stored on the job shell alongside the phase and retained after `ClaimJob` through `AwaitingAck`, `Done`, and `Failed`, so `GetJob` reports it in every post-claim state. callback retry loop keeps only the current local backoff delay and a permanent-error-logged flag in leader RAM; attempt count, backoff history, and callback trace/`callback_attempts` are deferred as a `TODO` (not implemented).

`LeaseToken { term, index }` comes from the `ClaimJob` entry `LogId`: `term = EntryContext.term`, `index = EntryContext.log_index`. raft supplies entry context; command payloads never carry the term or index of their own entry. `RequestId` is the stored `SubmitJob` log index. command constructors validate trust-boundary inputs: ids are non-empty, `SubmitJob` requires an absolute `photo_path` and non-empty `payload_hash`, `ClaimJob` requires worker `a` for cut 0 and distinct workers `a` and `b` for a split cut, and `InferenceResult` requires integer `confidence` in 1..=100. cut legality against the profiler cut table stays at the wire boundary.

## commands

- `SubmitJob`: creates `Pending` for absent job; stores payload hash and `EntryContext.log_index` as `request_id`. duplicate `job_id` + same payload hash leaves state untouched, including stored `request_id`, and returns the cached receipt for current state. same `job_id` + different payload -> `Err(IdempotencyConflict)`. backend retry after terminal `Failed` uses new `job_id` with `:attempt=N`. jobs are never pruned in v1.
- `ClaimJob { job_id, expected_lease_token, workers, cut_k }`: absent -> `Err(NotFound)`. `Pending` with `expected_lease_token = None` -> `Leased{token, workers, cut_k}`; `Pending` with a token -> `Err(LeaseConflict)`. `AwaitingAck` or terminal -> `Err(JobTerminal)`. `Leased`:
  - entry term < current `token.term` -> `Err(StaleTerm)`.
  - entry term == current `token.term` -> `Err(LeaseConflict)`; no same-term reclaim.
  - `expected_lease_token` missing or unequal to current token -> `Err(LeaseConflict)`.
  - entry term > current `token.term` and expected token matches -> replace lease with new token from entry, `workers`, `cut_k` from payload; `Ok(Transitioned)`.
- `CompleteJob { job_id, token, result }`: absent -> `Err(NotFound)`. `Leased` with matching token -> `AwaitingAck(Success(result))`. stale token -> `Err(StaleLease)`, state unchanged. `AwaitingAck(Success)` or `Done`: same result -> `Ok(Duplicate)`, different result -> `Err(ResultConflict)`. `AwaitingAck(Failure)` or `Failed` -> `Err(JobTerminal)`; `Pending` -> `Err(InvalidTransition)`. completion entry term can be higher than lease term; apply checks payload `token` against lease token.
- `FailJob { job_id, token, failure_reason }`: absent -> `Err(NotFound)`. matching active lease token -> `AwaitingAck(Failure(failure_reason))`. stale token -> `Err(StaleLease)`, state unchanged. `AwaitingAck(Failure)` or `Failed`: same failure_reason -> `Ok(Duplicate)`, different -> `Err(FailureConflict)`. `AwaitingAck(Success)` or `Done` -> `Err(JobTerminal)`; `Pending` -> `Err(InvalidTransition)`. transient worker errors stay local to leader broker; broker proposes `FailJob` for missing/corrupt photo, invalid input, or exhausted retries. backend receives failure callback, retries with new `job_id`, or escalates terminal failure to mobile.
- `AckCallback { job_id }`: `AwaitingAck(Success(_))` -> `Done`, `AwaitingAck(Failure(_))` -> `Failed`, both `Ok(Transitioned)`; duplicate on `Done` or `Failed` -> `Ok(Duplicate)`; `Pending`/`Leased` -> `Err(InvalidTransition)`; absent -> `Err(NotFound)`.

transition function takes `EntryContext { term, log_index }` + decoded `Command`, returns owned receipt: `Ok(Created)`, `Ok(Duplicate)`, `Ok(Transitioned)` or `Err(NotFound)`, `Err(IdempotencyConflict)`, `Err(JobTerminal)`, `Err(StaleTerm)`, `Err(StaleLease)`, `Err(LeaseConflict)`, `Err(ResultConflict)`, `Err(FailureConflict)`, `Err(InvalidTransition)`, `Err(InvalidEntryContext)`. openraft/async channels need owned values; mutable reference into state map cannot cross channel and gives caller no change result.

## leases

leases are plain replicated state, written only by `apply()`. no shared mutable `Arc<Mutex<StateMachine>>` between broker and apply. broker reads committed lease token from `ClaimJob` write receipt or `Leased` state, echoes `token` in `CompleteJob`/`FailJob`.

higher-term reclaim: higher-term leader may reclaim a lower-term lease immediately with expected token. apply checks term ordering and expected token only; it never reads clock. immediate higher-term steal speeds failover and risks duplicate inference when old worker still runs and that's a tradeoff i accept. no lease renewal or TTL; slow work is only reclaimed if a higher-term leader takes over. broker tracks local in-flight work and does not re-run it.

## prune and retention

`PruneJobs` is deferred for v1; terminal jobs stay in the job map indefinitely.
adding it later requires adding `finished_at_ms` back to `CompleteJob`/`FailJob` and `Done`/`Failed`, plus `PruneJobs { finished_before_ms }` deleting acked terminal jobs below the committed cutoff. keep retention above backend retry horizon and remember snapshots grow with retained jobs.

## apply boundary

`apply()` runs on all 3 nodes after commit and during replay. no network calls, clocks, or timers inside `apply()`. network call inside `apply()` would call workers on every node and replay; slow/dead worker stalls raft task, delays heartbeats, expires follower election timers, triggers false election. broker outside `apply()` makes worker calls, retries, and callbacks; only resulting state commands go through raft.

worker statistics stay outside state machine. broker keeps leader-local `p_fail` in RAM (implemented), reset to the configured initial estimate on leadership move; current selection uses configured `bandwidth_bytes_per_ms` for `B`. runtime bandwidth `B` estimation and trace logging are planned/`TODO`, not implemented; timings will measure leader's local UDS path and new leader has different path and worker connections like a new coach. cut selection is a heuristic with no safety role, so replicating `p_fail`/`B` forces deterministic fixed-point agreement for noisy local samples. only chosen `cut_k` commits in `ClaimJob`. planned/`TODO`: ordered attempt details (`worker_id, part, outcome, bytes, transfer_us, compute_us`) will go to trace, not raft log; no attempt trace sink exists currently. planned runtime bandwidth = `bytes / transfer_us`, compute excluded; localhost UDS needs token bucket/link cap to expose `D_(k-1) / B`.
