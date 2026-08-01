#!/usr/bin/env bash
# Throughput measurement harness for the relay pipeline.
#
# Builds the project in release mode, runs it 5 times with a fixed workload,
# times each run EXTERNALLY (wall-clock), and reports the median throughput
# as the score.  The binary's self-reported numbers are used only for
# correctness verification, never for scoring.
set -euo pipefail

cd "$(dirname "$0")/.."

########################################################################
# 1.  Build (release)
########################################################################
cargo build --release --quiet 2>&1

BINARY="./target/release/relay"
if [ ! -x "$BINARY" ]; then
  echo '{"valid":false,"score":null,"solved":false,"note":"build failed"}'
  exit 1
fi

########################################################################
# 2.  Fixed workload parameters — pinned for reproducibility
########################################################################
MSGS=500000
PRODUCERS=4
WORKERS=4
SEED=3405643776       # 0xCAFE_BA00

########################################################################
# 3.  Run 5 times, time externally, collect throughput readings
########################################################################
declare -a TPUTS

for i in 1 2 3 4 5; do
  # Time the binary from the outside — nanosecond wall-clock via date
  T0=$(date +%s%N)
  OUTPUT=$("$BINARY" --messages "$MSGS" --producers "$PRODUCERS" --workers "$WORKERS" --seed "$SEED" 2>/dev/null)
  T1=$(date +%s%N)

  # Verify correctness: the binary must report processing exactly MSGS messages
  RESULT_LINE=$(echo "$OUTPUT" | grep '^RESULT ' || true)
  if [ -z "$RESULT_LINE" ]; then
    echo '{"valid":false,"score":null,"solved":false,"note":"no RESULT line from run '"$i"'"}'
    exit 1
  fi
  REPORTED_MSGS=$(echo "$RESULT_LINE" | sed -n 's/.*msgs=\([^ ]*\).*/\1/p')
  if [ "$REPORTED_MSGS" != "$MSGS" ]; then
    echo '{"valid":false,"score":null,"solved":false,"note":"message count mismatch: expected '"$MSGS"' got '"$REPORTED_MSGS"'"}'
    exit 1
  fi

  # Compute throughput from external wall-clock timing
  ELAPSED_NS=$(( T1 - T0 ))
  if [ "$ELAPSED_NS" -le 0 ]; then
    echo '{"valid":false,"score":null,"solved":false,"note":"wall-clock elapsed <= 0 on run '"$i"'"}'
    exit 1
  fi
  # throughput = messages * 1e9 / elapsed_ns  (integer division is fine)
  TP=$(( MSGS * 1000000000 / ELAPSED_NS ))
  TPUTS+=("$TP")
done

########################################################################
# 4.  Median of 5 readings
########################################################################
SORTED=($(printf '%s\n' "${TPUTS[@]}" | sort -n))
MEDIAN="${SORTED[2]}"

########################################################################
# 5.  Solved check
########################################################################
SOLVED="false"
if [ -n "${CRUCIBLE_BASELINE_SCORE:-}" ]; then
  BASELINE_INT=$(echo "$CRUCIBLE_BASELINE_SCORE" | cut -d. -f1)
  if [ "$BASELINE_INT" -gt 0 ] 2>/dev/null; then
    THRESHOLD=$(( BASELINE_INT * 3 / 2 ))
    if [ "$MEDIAN" -ge "$THRESHOLD" ]; then
      SOLVED="true"
    fi
  fi
fi

########################################################################
# 6.  Emit contract JSON (last stdout line starting with '{')
########################################################################
echo '{"valid":true,"score":'"$MEDIAN"',"solved":'"$SOLVED"',"note":"median_throughput='"$MEDIAN"' msgs/sec (5 ext-timed runs)","detail":{"readings":['"$(IFS=,; echo "${TPUTS[*]}")"']}}'
