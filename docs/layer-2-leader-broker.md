# layer 2 leader broker

part of [layer 2 design](layer-2-design.md).

## leader broker

watcher runs only on leader, reads committed state; picks `Pending`, unreclaimed `Leased`, expired own-lease, `Done{acked:false}`/`Failed{acked:false}` needing callback. on leadership move, new leader scans state machine: `Pending` + stale `Leased` run inference under new claim token; unacked `Done`/`Failed` go straight to callback loop; `acked:true` needs nothing. terminal failure jobs leave only via failure callback loop or prune cutoff.

cut selection reads profiler `cuts.csv`, one row per legal cut: `cut, after_module, output_elements, output_bytes`. legal cuts after residual block add + activation where exactly one tensor crosses; inside block also crosses identity path, rejected. cut 0 runs full model on one worker, ignores `part`. worker checks cut against own table; both sides pin model + cut table to agree.

two-worker split/failure: broker calls `PART_FIRST` on worker A with `request_id`, `cut = k*`, input shape/dtype/payload; A returns boundary activation tensor. broker holds it in RAM, calls `PART_SECOND` on worker B with same `request_id` + activation shape/dtype/payload; B returns label + confidence. B dies mid-flight -> retry `PART_SECOND` on another healthy worker with buffered tensor + same `request_id`, skip `PART_FIRST`. healthy path pays 2 RPCs, one extra socket copy, activation memory in Rust; gain stateless workers + fast mid-flight recovery. every call has deadline; both sides set 64 MiB cap so real activation misses 4 MiB gRPC default.

callback loop: `CompleteJob` commits (`Done{acked:false}`) -> leader sends `PATCH /api/v1/incidents/{id}/vision` to `achtung` with `job_id`, `status = tagged`, label, confidence, attempts; retries in leader RAM until HTTP 200; proposes `AckCallback` -> `acked: true`. `FailJob` commits (`Failed{acked:false}`) -> same loop sends `status = failed`, `failure_stage`, `failure_reason`, `retryable`, attempts; retries RAM until 200; `AckCallback` -> `acked: true`. retry count/backoff in leader RAM + trace. at-least-once delivery: leader can crash after FastAPI commits patch before `AckCallback`. FastAPI patch idempotent by `job_id` + result: updates vision fields once, upserts hazard penalty keyed incident + job (no stacked second penalty), returns 200 on repeats, applies backend retry/escalation policy on `failed`. old leader's late completion rejected by lease token check.
