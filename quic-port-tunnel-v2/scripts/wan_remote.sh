#!/bin/bash
# Remote WAN-like run: set loopback MTU to 1500 and optional netem delay/loss,
# run profile_remote.py, then always restore the loopback qdisc/MTU.
#
# Usage:
#   wan_remote.sh OUTPUT_JSON DELAY_MS LOSS_PERCENT -- [profile_remote args]
#
# Example:
#   scripts/wan_remote.sh /tmp/wan-rtt80.json 40 1 -- \
#     --connections 2 --concurrency 16 32 --requests 300 --warmup 200 \
#     --server-io 2 --tcp-chunk 65536 --max-datagram 1452
#
# Requires passwordless sudo for `tc` and `ip link` on the benchmark VM.
set -e

out="$1"
delay="$2"
loss="$3"
shift 3
[ "$1" = "--" ] && shift

root="${TUNNEL_ROOT:-$HOME/tunnel-profile}"
cleanup() {
    sudo tc qdisc del dev lo root 2>/dev/null || true
    sudo ip link set lo mtu 65536
}
trap cleanup EXIT

cd "$root"
sudo ip link set lo mtu 1500
if [ "$delay" != "0" ] || [ "$loss" != "0" ]; then
    sudo tc qdisc replace dev lo root netem delay "${delay}ms" loss "${loss}%"
fi
python3 -B scripts/profile_remote.py --output "$out" "$@"
