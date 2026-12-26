#!/usr/bin/env bash
# Rotate treatment order across repetitions to reduce warm-cache and load bias.
set -euo pipefail
binary=$1
disk=$2
commits=$3
rounds=$4
stride=$5
modes=(stream full prune)
echo 'round,workload,mode,commits,commits_per_second,p50_us,p95_us,p99_us,max_us,drain_ms,passes,full_checkpoints,receipts_deleted,bytes_retired,main_bytes'
for ((round=1;round<=rounds;round++)); do
    for workload in jobs kv; do
        for ((i=0;i<3;i++)); do
            mode=${modes[$(((i+round-1)%3))]}
            echo "Round $round $workload $mode" >&2
            result=$("$binary" "$disk" "$workload" "$mode" "$commits" "$stride")
            echo "$round,$result" | tee /dev/stderr
        done
    done
done
