#!/usr/bin/env bash
# Run the VIP return-path demo:
#   raw sinks on 5201/5202/5203, VIP on 5200, then echo-inject.
# After the first round trip, stop the primary sink and wait until
# quorum marks port 1 down. A second echo-inject is a new client and
# should land on port 2.
#
# Requires the session-table edits (echo-inject, ECHO reply, VIP sessions).

set -euo pipefail

cd "$(dirname "$0")/.."

if ! command -v ss >/dev/null 2>&1; then
    echo "ss is required (iproute2)" >&2
    exit 1
fi

for port in 5200 5201 5202 5203; do
    if ss -H -uln "sport = :${port}" | grep -q .; then
        echo "UDP :${port} is already in use. Stop the other demo first." >&2
        exit 1
    fi
done

echo "building dataplane_lab"
cargo build

# Line-buffer logs. println! is block-buffered when stdout is a file,
# and the quorum wait reads that file while the VIP is still running.
if command -v stdbuf >/dev/null 2>&1; then
    bin=(stdbuf -oL -eL ./target/debug/dataplane_lab)
else
    bin=(./target/debug/dataplane_lab)
fi
logdir="$(mktemp -d "${TMPDIR:-/tmp}/echo-vip.XXXXXX")"
pids=()

cleanup() {
    local pid
    for pid in "${pids[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait "${pids[@]}" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

start() {
    local name=$1
    shift
    "$@" >"${logdir}/${name}.log" 2>&1 </dev/null &
    pids+=("$!")
    echo "started ${name} pid $!"
}

wait_udp() {
    local port=$1
    local _
    for _ in $(seq 1 50); do
        if ss -H -uln "sport = :${port}" | grep -q .; then
            return 0
        fi
        sleep 0.1
    done
    echo "timed out waiting for UDP :${port}" >&2
    echo "log ${logdir}" >&2
    return 1
}

wait_quorum_down() {
    local deadline=$((SECONDS + 15))
    while ((SECONDS < deadline)); do
        if grep -q '\[quorum\] port 1 is DOWN' "${logdir}/vip.log"; then
            return 0
        fi
        sleep 0.2
    done
    echo "timed out waiting for quorum to mark port 1 DOWN" >&2
    return 1
}

start sink-5201 "${bin[@]}" raw-sink 5201
start sink-5202 "${bin[@]}" raw-sink 5202
start sink-5203 "${bin[@]}" raw-sink 5203
start vip "${bin[@]}" vip

wait_udp 5201
wait_udp 5202
wait_udp 5203
wait_udp 5200

echo
echo "round 1: echo through the primary"
"${bin[@]}" echo-inject | tee "${logdir}/echo-1.log"

if ! grep -q 'ECHO-REPLY' "${logdir}/echo-1.log"; then
    echo "no ECHO-REPLY. Compile in the session-table echo path first." >&2
    echo "logs: ${logdir}" >&2
    exit 1
fi

echo
echo "stopping primary sink 5201 and waiting for quorum"
kill "${pids[0]}"
wait "${pids[0]}" 2>/dev/null || true
wait_quorum_down

echo
echo "round 2: a new client should move to port 2"
"${bin[@]}" echo-inject | tee "${logdir}/echo-2.log"

echo
echo "logs: ${logdir}"
echo "--- vip ---"
grep -E 'new session|stick port|quorum' "${logdir}/vip.log" || true
echo "--- sinks ---"
grep -H 'RAW SINK' "${logdir}"/sink-*.log || true
