# Autoresearch results log (read this before proposing a change)

## Goal
# Pipeline throughput does not scale with concurrency

## Problem

The relay pipeline's throughput plateaus well below what the hardware can sustain
and actively *regresses* when adding more producers or workers beyond a small
count. On a multi-core machine the pipeline uses only a fraction of the
available CPU, behaving as though stages are serialized rather than running in
parallel.

Observed behavior at default settings (~2 producers, 4 workers, 1M messages):

- Throughput lands around 500-600k msgs/sec — far below what an in-memory
  pipeline should achieve on modern hardware.
- Adding producers beyond ~4 causes throughput to *drop*, not rise.
- Increasing workers does not meaningfully raise the ceiling.
- Tail latency (p99) blows out relative to median (p50) under higher
  concurrency, indicating contention or serialization under load.

The pipeline should scale with the number of cores/threads available, or at
minimum not regress when concurrency is increased.

## Measurement

The gate builds the project in release mode and runs it with a fixed workload
(500k messages, 4 producers, 4 workers, deterministic seed). It executes 5
runs internally and reports the **median throughput** (msgs/sec) as the score.

- **Score**: median throughput in msgs/sec (integer).
- **Direction**: higher is better.
- **Solved**: throughput exceeds 1.5x the baseline measurement.

## Constraints

- The pipeline must still process all messages correctly — every message
  produced must flow through transform and reach the sink. The total message
  count in the summary must remain accurate.
- Existing tests (`cargo test`) must continue to pass.
- Do not modify files under `tools/` — the measurement harness is frozen.
## This run

| iter | decision | note | detail |
| --- | --- | --- | --- |
| 0 | baseline | median_throughput=294490 msgs/sec (5 ext-timed runs) | {"readings":[294490,280310,333724,294431,364529]} |
