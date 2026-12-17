# consensus-prod

rust `openraft` (tokio async-native) control-plane coordinator, leader-only split-inference broker, and consensus-level jsonl trace layer (deferred/TODO).

## boundaries

- **control plane (`openraft`)**: replicates job metadata only (`SubmitJob`, `ClaimJob`, `CompleteJob`, `AckCallback`, `FailJob`). images and activation tensors never enter the raft log (`DEC-006`).
- **data plane (leader-only broker, outside `RaftStateMachine::apply()`)**: runs one fixed `MobileNetV3-Large` binary classifier, computes fault-aware cut `k*`, brokers `PART_FIRST` and `PART_SECOND` over uds gRPC (`inference.v1`, 64 MiB max message size), retries failed parts under the same `request_id`, and uses a configurable static bandwidth estimate (`CONSENSUS_BANDWIDTH_BYTES_PER_MS`) for localhost novelty 2 experiments; runtime bandwidth measurement and traffic throttling are deferred as `TODO`.
- **northbound (`achtung` fastapi)**: exposes `coordinator.v1` (`SubmitJob`, `GetJob`) over tcp gRPC. on `CompleteJob` commit, fires an idempotent `PATCH /api/v1/incidents/{id}/vision` callback until any `2xx`, then commits `AckCallback`. retries use capped exponential backoff starting at `callback_retry_delay` and ramping exponentially to `callback_max_retry_delay`; `408`/`429` are transient, other `4xx` responses are logged once and retried with the same backoff without `AckCallback`.
- **trace layer (deferred/TODO)**: planned append-only consensus-level jsonl sink (`RoleChange`, `LeaderChange`, `TermAdvance`, `CommitAdvance`, peer rpc events, job lifecycle, cut selection). end-to-end distributed tracing (`traceparent` + otel) is also deferred as a `TODO`.

## run coordinator cluster

build with `cargo build --bin consensus-rs`, then start each node with its own node id, raft address, and coordinator address using the env vars below.

required env:

- `CONSENSUS_NODE_ID`, `CONSENSUS_RAFT_ADDR`, `CONSENSUS_COORDINATOR_ADDR`
- `CONSENSUS_PEERS` (`id=raft_addr,...`)
- optional `CONSENSUS_COORDINATOR_PEERS` (`id=host:port,...`) for `leader_hint`
- `CONSENSUS_WORKERS` (`id=/path/to/worker.sock,...`; required, non-empty, nonzero unique worker ids, unique non-empty socket paths)
- `CONSENSUS_CUTS` (path to the profiler cut table)
- `CONSENSUS_CALLBACK_URL` (for example `http://127.0.0.1:8000`)
- `CONSENSUS_BOOTSTRAP=1` on one node only
- optional `CONSENSUS_WORKER_CONNECT_TIMEOUT_SECS`, `CONSENSUS_BANDWIDTH_BYTES_PER_MS`, `CONSENSUS_BROKER_MS`, `CONSENSUS_INITIAL_P_FAIL`

start Python inference workers before the cluster; workers must serve `inference.v1.Inference` and health service `inference.v1.Inference` as `SERVING`.
