# layer 2 paper mapping

part of [layer 2 design](layer-2-design.md).

## paper mapping

paper: En Li, Liekang Zeng, Zhi Zhou, Xu Chen, "Edge AI: On-Demand Accelerating Deep Neural Network Inference via Edge Computing".

Edgent's two knobs:

- DNN partitioning splits model into two parts across device + edge server; layers before cut run on one side, after cut on the other, intermediate activation crosses link. optimizer minimizes estimated latency under deadline. branch ending at layer N, cut p:

  A(p) = sum(j < p) ES_j + sum(j >= p) ED_j + Input / B + D_(p-1) / B

  `ES_j`/`ED_j` come from per-layer-type regression models: paper profiles each layer on device + edge server, fits linear models from Table I features, predicts layer latency. static bandwidth uses regression model + exhaustive cut-point search. dynamic bandwidth maps bandwidth states to precomputed plans via configuration map from historical traces + reward on accuracy/throughput, then runtime change point detection moves to matching state.
- DNN right-sizing trains branchy model with early exits, trading accuracy for shorter branch under tight deadline. paper combines partitioning + right-sizing to maximize accuracy while meeting deadline.

we keep partitioning, drop right-sizing for now: disaster photo pipeline is async, server-side workers have enough compute, deadline is soft; wrong hazard labels can penalize a main road, so early-exit accuracy loss buys little. one fixed `MobileNetV3-Large` binary classifier is used; cut selection picks the split point of that model. deep learning rubric asks for paper summary, matching proposal, practical implementation matching paper, section lab notebooks; fault-aware partitioning + clean split wrapper covers scope. branchy training, extra exits, wider proto fields out of current work.

role mapping: paper device -> worker A; paper edge server -> worker B; Rust leader broker between owns cut choice, routing, retries. input photo already local, so `Input / B` disappears; activation still crosses broker boundary, so `D_(k-1)` stays. split latency for cut k:

T(k) = sum(j < k) ED_j + sum(j >= k) ES_j + D_(k-1) / B + RTT + C_broker

`C_broker` = measured extra UDS call + copy cost from two-worker split in `DEC-006`. broker adds one failure term for split paper extension:

k* = argmin_k [ T(k) + p_fail * (C_broker + D_(k-1) / B) ]

`p_fail` = leader-local worker failure estimate (EWMA from RPC outcomes, implemented). `B` is currently the configured static `bandwidth_bytes_per_ms`; runtime per-worker estimation from `bytes / transfer_us` and trace logging are deferred as `TODO`. `p_fail` lives in broker RAM and resets on leadership move; chosen `cut_k` commits in `ClaimJob`. high `p_fail` or low `B` pushes `k*` toward smaller `D_(k-1)`. localhost UDS `B` high enough that `D_(k-1) / B` hides under `C_broker`, so experiment throttles/simulates `B` to expose term.

limits: paper assumes fixed compute resources + stable or piecewise stationary bandwidth trace. our worker failure term is simple expected retry cost; real retry may skip `PART_FIRST` when activation buffered. early stages run both workers on same machine/host, so link model simulated. moving last layers to phone later restores real device-edge link and needs phone latency profiling + mobile bandwidth model.
