#!/usr/bin/env bash
set -euo pipefail
systemctl is-enabled --quiet wg-quick@atlaswg
systemctl is-active --quiet wg-quick@atlaswg
test "$(systemctl show wg-quick@atlaswg -p Restart --value)" = on-failure
test "$(sysctl -n net.ipv4.ip_forward)" = 1
test "$(wg show atlaswg listen-port)" = 51820
nft list table inet atlas_kafka_tunnel >/dev/null
wg show atlaswg public-key
wg show atlaswg allowed-ips
