#!/usr/bin/env bash
# Rendered by vpn.py with validated private broker address and public peer keys.
set -euo pipefail
umask 077
install -d -m 700 /etc/wireguard
staging=$(mktemp -d)
trap 'rm -rf "$staging"' EXIT
cat > "$staging/atlaswg.nft" <<'NFT'
table inet atlas_kafka_tunnel {
    chain input {
        type filter hook input priority -50; policy accept;
        iifname "atlaswg" drop
    }
    chain forward {
        type filter hook forward priority -50; policy accept;
        iifname "atlaswg" oifname "ens5" ip saddr 10.203.47.0/28 ip daddr @BROKER_IP@ tcp dport 9098 ct state { new, established } accept
        iifname "ens5" oifname "atlaswg" ip saddr @BROKER_IP@ ip daddr 10.203.47.0/28 tcp sport 9098 ct state established accept
        iifname "atlaswg" drop
        oifname "atlaswg" drop
    }
    chain nat_out {
        type nat hook postrouting priority srcnat; policy accept;
        iifname "atlaswg" oifname "ens5" ip saddr 10.203.47.0/28 ip daddr @BROKER_IP@ tcp dport 9098 masquerade
    }
}
NFT
{
    printf '[Interface]\nAddress = 10.203.47.1/28\nListenPort = 51820\nMTU = 1380\nPrivateKey = '
    cat /etc/wireguard/atlas-gateway.key
    printf 'PostUp = nft -f /etc/wireguard/atlaswg.nft\nPostDown = nft delete table inet atlas_kafka_tunnel\n\n'
    cat <<'PEERS'
@PEERS@
PEERS
} > "$staging/atlaswg.conf"

install -d -m 755 /etc/systemd/system/wg-quick@atlaswg.service.d
cat >/etc/systemd/system/wg-quick@atlaswg.service.d/10-recovery.conf <<'UNIT'
[Unit]
Wants=network-online.target
After=network-online.target systemd-sysctl.service

[Service]
Restart=on-failure
RestartSec=5s
UNIT
# Check the firewall transaction before applying it. A table may already exist.
if nft list table inet atlas_kafka_tunnel >/dev/null 2>&1; then
    { printf 'delete table inet atlas_kafka_tunnel\n'; cat "$staging/atlaswg.nft"; } > "$staging/check.nft"
else
    cp "$staging/atlaswg.nft" "$staging/check.nft"
fi
nft -c -f "$staging/check.nft"
active=false
systemctl is-active --quiet wg-quick@atlaswg && active=true
if "$active" && ! cmp -s "$staging/atlaswg.nft" /etc/wireguard/atlaswg.nft; then
    # Atomically replace the scoped firewall only, without interrupting the tunnel.
    nft -f "$staging/check.nft"
fi
install -m 600 "$staging/atlaswg.nft" /etc/wireguard/atlaswg.nft
if ! cmp -s "$staging/atlaswg.conf" /etc/wireguard/atlaswg.conf; then
    install -m 600 "$staging/atlaswg.conf" /etc/wireguard/atlaswg.conf
    if "$active"; then
        # The interface address and port are fixed. Update the peer list in place.
        wg syncconf atlaswg <(wg-quick strip atlaswg)
    fi
fi
systemctl daemon-reload
systemctl enable --now wg-quick@atlaswg
nft list table inet atlas_kafka_tunnel >/dev/null
printf 'net.ipv4.ip_forward = 1\n' > /etc/sysctl.d/90-atlas-kafka-tunnel.conf
sysctl -p /etc/sysctl.d/90-atlas-kafka-tunnel.conf >/dev/null
systemctl is-active wg-quick@atlaswg
