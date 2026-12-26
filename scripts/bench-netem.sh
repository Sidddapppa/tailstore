#!/usr/bin/env bash
# Tier 2 bottlenecked WAN/mobile performance benchmark harness using
# Linux ip netns + bridge + veth + tc netem/tbf (and optional DERP relay / cgroup v2 throttling).
#
# Usage:
#   sudo ./scripts/bench-netem.sh [options]
#   ./scripts/bench-netem.sh --dry-run [options]
#
# Options:
#   --profiles LIST       Comma-separated node profiles (default: fiber,cable,cable,wifi,lte)
#                         Available: fiber, cable, wifi, lte
#   --uploader IDX        Index of uploading/downloading node (default: 0)
#   --file-size BYTES     Benchmark payload size in bytes (default: 4194304 = 4 MiB)
#   --iterations N        Number of upload+download benchmark iterations (default: 3)
#   --no-netem            Skip tc netem/tbf shaping (unthrottled veth baseline)
#   --force-derp          Block direct node-to-node UDP to force local DERP relay fallback
#   --cpu-quota PCT       Wrap nodes with systemd-run --scope -p CPUQuota=PCT% (e.g. 50)
#   --io-write-max SPEC   Wrap nodes with systemd-run -p IOWriteBandwidthMax=SPEC (e.g. "/dev/nvme0n1 20M")
#   --run-user USER       Unprivileged user to run decentralized_nas/testcontrol (default: $SUDO_USER or $USER)
#   --bin-dir DIR         Directory containing decentralized_nas and testcontrol (default: <repo>/zig-out/bin)
#   --dry-run             Print planned topology and tc/ip commands without executing (no root required)
#   -h, --help            Show this help message

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

PROFILES_CSV="fiber,cable,cable,wifi,lte"
UPLOADER_IDX=0
FILE_SIZE=$((4 * 1024 * 1024))
ITERATIONS=3
USE_NETEM=1
FORCE_DERP=0
CPU_QUOTA=""
IO_WRITE_MAX=""
RUN_USER="${SUDO_USER:-${USER:-root}}"
BIN_DIR="${REPO_ROOT}/zig-out/bin"
DRY_RUN=0

BRIDGE="br-ts"
BRIDGE_IP="10.200.0.1"
BRIDGE_CIDR="10.200.0.1/24"
NODE_SUBNET="10.200.0.0/24"
ADMIN_PORT=18080
NODE_CAPACITY_BYTES=$((512 * 1024 * 1024))

usage() {
    sed -n '2,23p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --profiles)     PROFILES_CSV="$2"; shift 2 ;;
        --uploader)     UPLOADER_IDX="$2"; shift 2 ;;
        --file-size)    FILE_SIZE="$2"; shift 2 ;;
        --iterations)   ITERATIONS="$2"; shift 2 ;;
        --no-netem)     USE_NETEM=0; shift ;;
        --force-derp)   FORCE_DERP=1; shift ;;
        --cpu-quota)    CPU_QUOTA="$2"; shift 2 ;;
        --io-write-max) IO_WRITE_MAX="$2"; shift 2 ;;
        --run-user)     RUN_USER="$2"; shift 2 ;;
        --bin-dir)      BIN_DIR="$2"; shift 2 ;;
        --dry-run)      DRY_RUN=1; shift ;;
        -h|--help)      usage; exit 0 ;;
        *)              echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
    esac
done

IFS=',' read -r -a PROFILES <<< "$PROFILES_CSV"
NUM_NODES="${#PROFILES[@]}"

if [[ "$NUM_NODES" -lt 2 ]]; then
    echo "Error: need at least 2 nodes in --profiles" >&2
    exit 2
fi
if [[ "$UPLOADER_IDX" -lt 0 || "$UPLOADER_IDX" -ge "$NUM_NODES" ]]; then
    echo "Error: --uploader ($UPLOADER_IDX) out of range 0..$((NUM_NODES - 1))" >&2
    exit 2
fi

# Profile table: returns "availability down_rate up_rate delay jitter dist loss"
profile_params() {
    case "$1" in
        fiber) echo "high 500mbit 500mbit 2ms 0.5ms none 0%" ;;
        cable) echo "high 100mbit 15mbit 15ms 3ms normal 0.05%" ;;
        wifi)  echo "low 30mbit 10mbit 25ms 8ms normal 0.3%" ;;
        lte)   echo "low 25mbit 5mbit 45ms 15ms normal 0.8%" ;;
        *)
            echo "Error: unknown profile '$1' (expected: fiber, cable, wifi, lte)" >&2
            exit 2
            ;;
    esac
}

# Validate all profiles up front and compute HA/LA counts for fault tolerance.
HA_COUNT=0
LA_COUNT=0
for p in "${PROFILES[@]}"; do
    read -r avail _ <<< "$(profile_params "$p")"
    if [[ "$avail" == "high" ]]; then
        HA_COUNT=$((HA_COUNT + 1))
    else
        LA_COUNT=$((LA_COUNT + 1))
    fi
done

FT_HIGH=$(( HA_COUNT >= 2 ? 1 : 0 ))
FT_LOW=$(( LA_COUNT >= 2 ? 1 : 0 ))
if [[ $((FT_HIGH + FT_LOW)) -eq 0 ]]; then
    if [[ "$HA_COUNT" -ge 1 ]]; then FT_HIGH=1; else FT_LOW=1; fi
fi

run_cmd() {
    if [[ "$DRY_RUN" -eq 1 ]]; then
        echo "[dry-run] $*"
    else
        "$@"
    fi
}

apply_qdisc() {
    local prefix="$1" # empty for host interface, or "ip netns exec ts-nodeN"
    local iface="$2"
    local rate="$3"
    local delay="$4"
    local jitter="$5"
    local dist="$6"
    local loss="$7"

    local netem_args=(tc qdisc replace dev "$iface" root handle 1: netem delay "$delay" "$jitter")
    if [[ "$dist" != "none" ]]; then
        netem_args+=(distribution "$dist")
    fi
    if [[ "$loss" != "0%" ]]; then
        netem_args+=(loss "$loss")
    fi
    # Override netem's 1000-packet default limit to prevent artificial bufferbloat on slow links.
    netem_args+=(limit 100)

    local tbf_args=(tc qdisc add dev "$iface" parent 1:1 handle 10: tbf rate "$rate" burst 32kbit latency 50ms)

    if [[ -n "$prefix" ]]; then
        # shellcheck disable=SC2086
        run_cmd $prefix "${netem_args[@]}"
        # shellcheck disable=SC2086
        run_cmd $prefix "${tbf_args[@]}"
    else
        run_cmd "${netem_args[@]}"
        run_cmd "${tbf_args[@]}"
    fi
}

apply_derp_udp_block() {
    local ns="$1"
    if command -v nft >/dev/null 2>&1; then
        run_cmd ip netns exec "$ns" nft -f - <<EOF
table ip ts_derp_only {
    chain output {
        type filter hook output priority 0; policy accept;
        ip daddr $BRIDGE_IP accept
        ip daddr $NODE_SUBNET udp dport 1-65535 drop
    }
}
EOF
    elif command -v iptables >/dev/null 2>&1; then
        run_cmd ip netns exec "$ns" iptables -A OUTPUT -d "$BRIDGE_IP" -j ACCEPT
        run_cmd ip netns exec "$ns" iptables -A OUTPUT -d "$NODE_SUBNET" -p udp -j DROP
    else
        echo "Warning: neither nft nor iptables found; cannot enforce --force-derp" >&2
    fi
}

if [[ "$DRY_RUN" -eq 0 ]]; then
    if [[ "$(id -u)" -ne 0 ]]; then
        echo "Error: must run with CAP_NET_ADMIN (e.g. sudo $0 ...) unless --dry-run is set" >&2
        exit 1
    fi
    for tool in ip tc curl python3; do
        if ! command -v "$tool" >/dev/null 2>&1; then
            echo "Error: required tool '$tool' not found in PATH" >&2
            exit 1
        fi
    done
    if [[ ! -x "${BIN_DIR}/decentralized_nas" || ! -x "${BIN_DIR}/testcontrol" ]]; then
        echo "Error: binaries not found in ${BIN_DIR}. Run 'zig build' first." >&2
        exit 1
    fi
fi

WORK_DIR=""
TC_PID=""
declare -a NODE_PIDS=()

cleanup() {
    set +e
    for pid in "${NODE_PIDS[@]:-}"; do
        [[ -n "$pid" ]] && kill -TERM "$pid" 2>/dev/null
    done
    [[ -n "$TC_PID" ]] && kill -TERM "$TC_PID" 2>/dev/null
    wait 2>/dev/null || true

    if [[ "$DRY_RUN" -eq 0 ]]; then
        for ((i = 0; i < NUM_NODES; i++)); do
            ip netns del "ts-node${i}" 2>/dev/null || true
        done
        ip link del "$BRIDGE" 2>/dev/null || true
        [[ -n "$WORK_DIR" && -d "$WORK_DIR" ]] && rm -rf "$WORK_DIR"
    fi
}
trap cleanup EXIT INT TERM

echo "=== Tailstore Tier 2 Netem Benchmark ==="
echo "  Nodes:        ${NUM_NODES} (${PROFILES_CSV})"
echo "  Fault tol:    high=${FT_HIGH}, low=${FT_LOW}"
echo "  Uploader:     node-${UPLOADER_IDX} (${PROFILES[$UPLOADER_IDX]})"
echo "  File size:    ${FILE_SIZE} bytes"
echo "  Iterations:   ${ITERATIONS}"
echo "  tc netem:     $( [[ "$USE_NETEM" -eq 1 ]] && echo enabled || echo disabled )"
echo "  Transport:    $( [[ "$FORCE_DERP" -eq 1 ]] && echo "DERP relay forced" || echo "Direct WireGuard UDP" )"
echo "  Run user:     ${RUN_USER}"
[[ -n "$CPU_QUOTA" ]] && echo "  CPUQuota:     ${CPU_QUOTA}%"
[[ -n "$IO_WRITE_MAX" ]] && echo "  IOWriteMax:   ${IO_WRITE_MAX}"
echo ""

# 1. Create host bridge br-ts (10.200.0.1/24)
run_cmd ip link del "$BRIDGE" 2>/dev/null || true
run_cmd ip link add "$BRIDGE" type bridge
run_cmd ip addr add "$BRIDGE_CIDR" dev "$BRIDGE"
run_cmd ip link set "$BRIDGE" up

# 2. Create per-node network namespaces, veth pairs, and asymmetric netem/tbf qdiscs
for ((i = 0; i < NUM_NODES; i++)); do
    ns="ts-node${i}"
    veth_host="veth-n${i}"
    node_ip="10.200.0.$((10 + i))"
    prof="${PROFILES[$i]}"
    read -r avail down_rate up_rate delay jitter dist loss <<< "$(profile_params "$prof")"

    echo "Configuring ${ns} (${node_ip}) profile=${prof} avail=${avail} down=${down_rate} up=${up_rate} delay=${delay}+/-${jitter} loss=${loss}"

    run_cmd ip netns del "$ns" 2>/dev/null || true
    run_cmd ip netns add "$ns"
    run_cmd ip link add "$veth_host" type veth peer name eth0 netns "$ns"
    run_cmd ip link set "$veth_host" master "$BRIDGE"
    run_cmd ip link set "$veth_host" up

    run_cmd ip netns exec "$ns" ip link set lo up
    run_cmd ip netns exec "$ns" ip addr add "${node_ip}/24" dev eth0
    run_cmd ip netns exec "$ns" ip link set eth0 up
    run_cmd ip netns exec "$ns" ip route add default via "$BRIDGE_IP"

    if [[ "$USE_NETEM" -eq 1 ]]; then
        # Host-side veth egress shapes node DOWNLOAD; ns-side eth0 egress shapes node UPLOAD.
        apply_qdisc "" "$veth_host" "$down_rate" "$delay" "$jitter" "$dist" "$loss"
        apply_qdisc "ip netns exec $ns" "eth0" "$up_rate" "$delay" "$jitter" "$dist" "$loss"
    fi

    if [[ "$FORCE_DERP" -eq 1 ]]; then
        apply_derp_udp_block "$ns"
    fi
done

if [[ "$DRY_RUN" -eq 1 ]]; then
    echo ""
    echo "[dry-run] Would launch testcontrol on ${BRIDGE_IP}, start ${NUM_NODES} decentralized_nas nodes as ${RUN_USER}, wait for tailnet convergence, and run ${ITERATIONS} upload/download iterations."
    exit 0
fi

# 3. Prepare unprivileged temp workspace
WORK_DIR="$(mktemp -d /tmp/tailstore-bench.XXXXXX)"
chown -R "${RUN_USER}:" "$WORK_DIR"

# 4. Launch testcontrol on host bridge 10.200.0.1
TC_OUT="${WORK_DIR}/testcontrol.url"
sudo -u "$RUN_USER" env -u HTTP_PROXY -u HTTPS_PROXY -u http_proxy -u https_proxy -u ALL_PROXY -u all_proxy \
    NO_PROXY="127.0.0.1,localhost,${BRIDGE_IP}" \
    "${BIN_DIR}/testcontrol" -listen "$BRIDGE_IP" > "$TC_OUT" 2>"${WORK_DIR}/testcontrol.err" &
TC_PID=$!

CONTROL_URL=""
for _ in $(seq 1 50); do
    if [[ -s "$TC_OUT" ]]; then
        CONTROL_URL="$(head -n1 "$TC_OUT")"
        break
    fi
    sleep 0.1
done
if [[ -z "$CONTROL_URL" ]]; then
    echo "Error: testcontrol failed to start:" >&2
    cat "${WORK_DIR}/testcontrol.err" >&2
    exit 1
fi
echo "Local testcontrol ready at ${CONTROL_URL}"

# 5. Launch N decentralized_nas nodes inside their respective namespaces as RUN_USER
for ((i = 0; i < NUM_NODES; i++)); do
    ns="ts-node${i}"
    prof="${PROFILES[$i]}"
    read -r avail _ <<< "$(profile_params "$prof")"

    node_dir="${WORK_DIR}/node-${i}"
    mkdir -p "$node_dir"
    cat > "${node_dir}/config.json" <<EOF
{
  "fault_tolerance": { "high": ${FT_HIGH}, "low": ${FT_LOW} },
  "availability": "${avail}",
  "capacity_bytes": ${NODE_CAPACITY_BYTES}
}
EOF
    chown -R "${RUN_USER}:" "$node_dir"

    cmd_prefix=(ip netns exec "$ns")
    if [[ -n "$CPU_QUOTA" || -n "$IO_WRITE_MAX" ]]; then
        cmd_prefix+=(systemd-run --quiet --scope)
        [[ -n "$CPU_QUOTA" ]] && cmd_prefix+=(-p "CPUQuota=${CPU_QUOTA}%")
        [[ -n "$IO_WRITE_MAX" ]] && cmd_prefix+=(-p "IOWriteBandwidthMax=${IO_WRITE_MAX}")
    fi

    "${cmd_prefix[@]}" sudo -u "$RUN_USER" \
        env -u HTTP_PROXY -u HTTPS_PROXY -u http_proxy -u https_proxy -u ALL_PROXY -u all_proxy \
        NO_PROXY="127.0.0.1,localhost,${BRIDGE_IP}" \
        TS_NO_LOGS_NO_SUPPORT=true \
        "${BIN_DIR}/decentralized_nas" serve \
            --app-dir "$node_dir" \
            --hostname "node-${i}" \
            --control-url "$CONTROL_URL" \
            --admin-listen "127.0.0.1:${ADMIN_PORT}" \
            --persistent \
        >"${node_dir}/ready.json" 2>"${node_dir}/node.err" &
    NODE_PIDS+=("$!")
done

# 6. Wait for all nodes to print ready line and converge on tailnet
for ((i = 0; i < NUM_NODES; i++)); do
    ready_file="${WORK_DIR}/node-${i}/ready.json"
    for _ in $(seq 1 150); do
        [[ -s "$ready_file" ]] && break
        sleep 0.2
    done
    if [[ ! -s "$ready_file" ]]; then
        echo "Error: node-${i} failed to start:" >&2
        cat "${WORK_DIR}/node-${i}/node.err" >&2
        exit 1
    fi
done

echo "Waiting for tailnet convergence (${NUM_NODES} nodes)..."
EXPECTED_PEERS=$((NUM_NODES - 1))
CONVERGED=0
for _ in $(seq 1 150); do
    all_ok=1
    for ((i = 0; i < NUM_NODES; i++)); do
        st="$(ip netns exec "ts-node${i}" curl -sS --max-time 2 "http://127.0.0.1:${ADMIN_PORT}/admin/status" 2>/dev/null || true)"
        if [[ -z "$st" ]]; then
            all_ok=0
            break
        fi
        online_peers="$(python3 -c '
import json, sys
d = json.loads(sys.argv[1])
if d.get("backend_state") != "Running":
    print(-1)
else:
    print(sum(1 for p in d.get("peers", []) if p.get("online") and p.get("ip")))
' "$st" 2>/dev/null || echo -1)"
        if [[ "$online_peers" -lt "$EXPECTED_PEERS" ]]; then
            all_ok=0
            break
        fi
    done
    if [[ "$all_ok" -eq 1 ]]; then
        CONVERGED=1
        break
    fi
    sleep 0.2
done

if [[ "$CONVERGED" -ne 1 ]]; then
    echo "Error: tailnet failed to converge within timeout" >&2
    exit 1
fi
echo "All ${NUM_NODES} nodes converged!"
echo ""

# 7. Generate benchmark payload and run timed upload + download iterations
PAYLOAD="${WORK_DIR}/payload.bin"
dd if=/dev/urandom of="$PAYLOAD" bs=1024 count=$(( (FILE_SIZE + 1023) / 1024 )) status=none
truncate -s "$FILE_SIZE" "$PAYLOAD"
chown "${RUN_USER}:" "$PAYLOAD"

UPLOADER_NS="ts-node${UPLOADER_IDX}"
TOTAL_UP_MS=0
TOTAL_DL_MS=0

printf "%-6s %-12s %-12s %-12s %-12s %-12s\n" "Iter" "Upload(ms)" "Up(MB/s)" "Download(ms)" "Down(MB/s)" "Shards(k+m)"
printf "%-6s %-12s %-12s %-12s %-12s %-12s\n" "----" "----------" "--------" "------------" "----------" "-----------"

for ((iter = 1; iter <= ITERATIONS; iter++)); do
    up_json="$(ip netns exec "$UPLOADER_NS" curl -sS -X POST \
        -H "Content-Type: application/json" \
        -d "{\"file_path\":\"${PAYLOAD}\"}" \
        "http://127.0.0.1:${ADMIN_PORT}/admin/upload")"

    read -r file_hash up_ms k_shards m_shards <<< "$(python3 -c '
import json, sys
d = json.loads(sys.argv[1])
if "error" in d:
    sys.stderr.write("Upload failed: " + d["error"] + "\n")
    sys.exit(1)
print(d["hash"], d["duration_ms"], d["data_shards"], d["parity_shards"])
' "$up_json")"

    out_file="${WORK_DIR}/reconstructed_${iter}.bin"
    dl_json="$(ip netns exec "$UPLOADER_NS" curl -sS -X POST \
        -H "Content-Type: application/json" \
        -d "{\"hash\":\"${file_hash}\",\"out_path\":\"${out_file}\"}" \
        "http://127.0.0.1:${ADMIN_PORT}/admin/download")"

    dl_ms="$(python3 -c '
import json, sys
d = json.loads(sys.argv[1])
if "error" in d:
    sys.stderr.write("Download failed: " + d["error"] + "\n")
    sys.exit(1)
print(d["duration_ms"])
' "$dl_json")"

    if ! cmp -s "$PAYLOAD" "$out_file"; then
        echo "Error: reconstructed file mismatch on iteration ${iter}!" >&2
        exit 1
    fi
    rm -f "$out_file"

    TOTAL_UP_MS=$((TOTAL_UP_MS + up_ms))
    TOTAL_DL_MS=$((TOTAL_DL_MS + dl_ms))

    read -r up_mbps dl_mbps <<< "$(python3 -c '
import sys
sz, u, d = int(sys.argv[1]), max(1, int(sys.argv[2])), max(1, int(sys.argv[3]))
print(f"{sz / 1048576.0 / (u / 1000.0):.2f} {sz / 1048576.0 / (d / 1000.0):.2f}")
' "$FILE_SIZE" "$up_ms" "$dl_ms")"

    printf "%-6d %-12d %-12s %-12d %-12s %d+%d\n" "$iter" "$up_ms" "$up_mbps" "$dl_ms" "$dl_mbps" "$k_shards" "$m_shards"
done

echo ""
python3 -c '
import sys
sz, n, tu, td = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
au = max(1.0, tu / n)
ad = max(1.0, td / n)
print(f"Average over {n} iterations ({sz / 1048576.0:.2f} MiB):")
print(f"  Upload:   {au:.1f} ms ({sz / 1048576.0 / (au / 1000.0):.2f} MB/s)")
print(f"  Download: {ad:.1f} ms ({sz / 1048576.0 / (ad / 1000.0):.2f} MB/s)")
' "$FILE_SIZE" "$ITERATIONS" "$TOTAL_UP_MS" "$TOTAL_DL_MS"
