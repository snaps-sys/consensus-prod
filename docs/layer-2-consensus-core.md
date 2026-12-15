# layer 2 consensus core

part of [layer 2 design](layer-2-design.md).

## state

raft log = append-only commands. state machine = job map keyed by `job_id` + stored payload hash for dedup. job appears in several log entries; last applied command decides state. state changes only through committed commands. raft replicates entries to quorum, commits them, then every node applies them in log order. this is not 2PC.

visible states: `Pending`, `Leased`, `Done`, `Failed`. `Done` stores result, worker `attempts`, `finished_at_ms`, `acked: bool`; `Failed` stores `failure_stage`, `failure_reason`, `retryable`, worker `attempts`, `finished_at_ms`, `acked: bool`. `acked` records callback delivery. `attempts` counts worker RPC attempts for a job, one per worker call attempt across parts. callback attempt count and backoff stay in leader RAM and trace under `callback_attempts`.

`LeaseToken { term, index }` comes from the `ClaimJob` entry `LogId`: `term = EntryContext.term`, `index = EntryContext.log_index`. raft supplies entry context; command payloads never carry the term or index of their own entry.

## commands

- `SubmitJob`: creates `Pending` for absent job; stores payload hash and `EntryContext.log_index` as `request_id`. duplicate `job_id` + same payload hash leaves state untouched, including stored `request_id` and `acked`, and returns the cached receipt for current state. same `job_id` + different payload -> `Err(IdempotencyConflict)`. backend retry after `Failed{retryable:true}` uses new `job_id` with `:attempt=N`; this key is separate from worker `attempts`. pruned jobs behave as absent; retention must exceed backend retry horizon.
- `ClaimJob { job_id, expected_lease_token, expires_at_ms, workers, cut_k }`: absent -> `Err(NotFound)`. `Pending` with `expected_lease_token = None` -> `Leased{leader_id, token, expires_at_ms, workers, cut_k}`; `Pending` with a token -> `Err(LeaseConflict)`. terminal -> `Err(JobTerminal)`. `Leased`:
  - entry term < current `token.term` -> `Err(StaleTerm)`.
  - `expected_lease_token` missing or unequal to current token -> `Err(LeaseConflict)`.
  - expected token matches -> replace lease with new token from entry, `expires_at_ms`, `workers`, `cut_k` from payload; `Ok(Transitioned)`.
- `CompleteJob { job_id, token, result, attempts, finished_at_ms }`: absent -> `Err(NotFound)`. `Leased` with matching token -> `Done{result, attempts, finished_at_ms, acked: false}`. stale token -> `Err(StaleLease)`, state unchanged. `Done` with same result -> `Ok(Duplicate)`, different result -> `Err(ResultConflict)`. terminal failure -> `Err(JobTerminal)`; other states -> `Err(InvalidTransition)`. completion entry term can be higher than lease term; apply checks payload `token` against lease token.
- `FailJob { job_id, token, failure_stage, failure_reason, retryable, attempts, finished_at_ms }`: matching active lease token -> `Failed{... acked: false}`. stale token -> `Err(StaleLease)`, state unchanged. `Failed` with same failure fields -> `Ok(Duplicate)` without changing `acked`; different -> `Err(FailureConflict)`. `Done` -> `Err(JobTerminal)`; other states -> `Err(InvalidTransition)`. transient worker errors stay local to leader broker; broker proposes `FailJob` for missing/corrupt photo, invalid input, or exhausted retries. backend receives failure callback, retries with new `job_id` when `retryable`, or escalates terminal failure to mobile.
- `AckCallback { job_id }`: `Done{acked:false}` or `Failed{acked:false}` -> `acked: true`, visible state unchanged; duplicate on either state with `acked:true` -> `Ok(Duplicate)`; `Pending`/`Leased` -> `Err(InvalidTransition)`; absent -> `Err(NotFound)`.
- `PruneJobs { finished_before_ms }`: deletes every `Done{acked:true}` and `Failed{acked:true}` with `finished_at_ms < finished_before_ms`; `Ok(Transitioned)`. active jobs and unacked terminal jobs remain. repeated command is idempotent.

transition function takes `EntryContext { term, log_index }` + decoded `Command`, returns owned receipt: `Ok(Created)`, `Ok(Duplicate)`, `Ok(Transitioned)` or `Err(NotFound)`, `Err(IdempotencyConflict)`, `Err(JobTerminal)`, `Err(StaleTerm)`, `Err(StaleLease)`, `Err(LeaseConflict)`, `Err(ResultConflict)`, `Err(FailureConflict)`, `Err(InvalidTransition)`. openraft/async channels need owned values; mutable reference into state map cannot cross channel and gives caller no change result.

## leases

leases are plain replicated state, written only by `apply()`. no shared mutable `Arc<Mutex<StateMachine>>` between broker and apply. broker reads committed lease token from `ClaimJob` write receipt or `Leased` state, echoes `token` in `CompleteJob`/`FailJob`.

same-term reclaim: broker compares local clock to committed `expires_at_ms` and proposes `ClaimJob` with current token as `expected_lease_token`. higher-term leader may reclaim a lower-term lease immediately with expected token. apply checks term ordering and expected token only; it never reads clock. immediate higher-term steal speeds failover and risks duplicate inference when old worker still runs. no lease renewal; broker suppresses reclaim of its own in-flight task, and slow work past ttl can be reclaimed once leader state loses that task.

`expires_at_ms` belongs to one lease. claims at different times need different deadlines; replacement writes a fresh value, so old deadline cannot expire new lease. replica drift affects same-term reclaim timing; keep NTP assumption and conservative ttl. other timers stay local: RPC deadlines, worker call deadlines, callback backoff. prune cutoff is committed in its command.

## prune and retention

acked terminal jobs stay until `PruneJobs` removes them; unacked terminal jobs remain until `AckCallback` commits. leader broker proposes `PruneJobs` periodically with `finished_before_ms = leader_now - retention_ms`, keeping retention above backend retry horizon. committed cutoff makes every replica delete same set. prune changes logical state; raft snapshot compaction only drops old log entries and preserves logical state. early prune lets retried `SubmitJob` rerun inference; keeping all grows snapshots. exact forever dedup needs compact tombstones or longer retention.

## apply boundary

`apply()` runs on all 3 nodes after commit and during replay. no network calls, clocks, or timers inside `apply()`. network call inside `apply()` would call workers on every node and replay; slow/dead worker stalls raft task, delays heartbeats, expires follower election timers, triggers false election. broker outside `apply()` makes worker calls, retries, and callbacks; only resulting state commands go through raft.

worker statistics stay outside state machine. broker keeps leader-local `p_fail` + runtime bandwidth `B` in RAM and trace. timings measure leader's local UDS path; new leader has different path and worker connections. cut selection is a heuristic with no safety role, so replicating `p_fail`/`B` forces deterministic fixed-point agreement for noisy local samples. only chosen `cut_k` commits in `ClaimJob`. ordered attempt details (`worker_id, part, outcome, bytes, transfer_us, compute_us`) also go to trace, not raft log. bandwidth = `bytes / transfer_us`, compute excluded; localhost UDS needs token bucket/link cap to expose `D_(k-1) / B`.
