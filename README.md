# consensus-prod

rust `openraft` (tokio async-native) control-plane coordinator, leader-only split-inference broker, and consensus-level jsonl trace layer.

## boundaries

- **control plane (`openraft`)**: replicates job metadata only (`SubmitJob`, `ClaimJob`, `CompleteJob`, `AckCallback`, `FailJob`). images and activation tensors never enter the raft log (`DEC-006`).
- **data plane (leader-only broker, outside `RaftStateMachine::apply()`)**: runs one fixed `MobileNetV3-Large` binary classifier, computes fault-aware cut `k*`, brokers `PART_FIRST` and `PART_SECOND` over uds gRPC (`inference.v1`, 64 MiB max message size), retries failed parts under the same `request_id`, and supports a configurable link-bandwidth cap for localhost novelty 2 experiments.
- **northbound (`achtung` fastapi)**: exposes `coordinator.v1` (`SubmitJob`, `GetJob`) over tcp gRPC. on `CompleteJob` commit, fires an idempotent `PATCH /api/v1/incidents/{id}/vision` callback until HTTP `200`, then commits `AckCallback`.
- **trace layer**: append-only consensus-level jsonl sink (`RoleChange`, `LeaderChange`, `TermAdvance`, `CommitAdvance`, peer rpc events, job lifecycle, cut selection). end-to-end distributed tracing (`traceparent` + otel) is deferred as a `TODO`.
