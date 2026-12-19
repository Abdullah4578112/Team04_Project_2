#!/usr/bin/env bash
set -euo pipefail

IFACE="${1:-lo}"
PORT="${2:-9000}"
RUNS=5
TASKS=1000
BASE_SEED=42
STAMP="$(date +%Y%m%d_%H%M%S)"
OUT_ROOT="results_phase2_${STAMP}"

clear_netem() {
    sudo tc qdisc del dev "$IFACE" root 2>/dev/null || true
}
trap clear_netem EXIT

apply_netem() {
    local scenario="$1"
    clear_netem
    case "$scenario" in
        baseline|worker_crash)
            echo "[netem] None for $scenario"
            ;;
        severe_loss)
            echo "[netem] Applying loss 10% on $IFACE"
            sudo tc qdisc add dev "$IFACE" root netem loss 10%
            ;;
        delayed_acks)
            echo "[netem] Applying delay 150ms on Server outbound (UDP sport $PORT)"
            if sudo tc qdisc add dev "$IFACE" root handle 1: prio bands 3 2>/dev/null \
               && sudo tc qdisc add dev "$IFACE" parent 1:3 handle 30: netem delay 150ms 2>/dev/null \
               && sudo tc filter add dev "$IFACE" protocol ip parent 1:0 prio 3 u32 \
                    match ip protocol 17 0xff \
                    match ip sport "$PORT" 0xffff flowid 1:3 2>/dev/null; then
                echo "[netem] Applied server-outbound 150ms delay via prio+u32"
            else
                clear_netem
                echo "[netem] u32 filter unavailable; falling back to root netem delay 150ms"
                sudo tc qdisc add dev "$IFACE" root netem delay 150ms
            fi
            ;;
    esac
}

mkdir -p "$OUT_ROOT"

for scenario in baseline worker_crash severe_loss delayed_acks; do
    echo "=========================================="
    echo "Scenario: $scenario ($RUNS runs)"
    echo "=========================================="
    apply_netem "$scenario"

    for r in $(seq 1 "$RUNS"); do
        seed=$((BASE_SEED + r - 1))
        run_dir="${OUT_ROOT}/${scenario}/run_${r}_seed_${seed}"
        mkdir -p "$run_dir"

        TCPDUMP_PID=""
        if [ "$r" -le 2 ] && command -v tcpdump >/dev/null 2>&1; then
            sudo tcpdump -i "$IFACE" -w "${run_dir}/trace.pcap" "udp port $PORT" >/dev/null 2>&1 &
            TCPDUMP_PID=$!
            sleep 0.3
        fi

        python3 run_scenario.py \
            --scenario "$scenario" \
            --tasks "$TASKS" \
            --workers 4 \
            --seed "$seed" \
            --port "$PORT" \
            --frag-every 100 \
            --out-dir "$run_dir"

        if [ -n "$TCPDUMP_PID" ]; then
            sleep 0.2
            sudo kill -INT "$TCPDUMP_PID" 2>/dev/null || true
            wait "$TCPDUMP_PID" 2>/dev/null || true
        fi
    done

    clear_netem
done

python3 aggregate_results.py "$OUT_ROOT"
echo "All experiments complete! Results in: $OUT_ROOT"