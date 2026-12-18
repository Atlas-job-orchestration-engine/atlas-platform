#!/usr/bin/env bash
# Server key stays on the gateway's persistent EBS volume.
set -euo pipefail
umask 077
if ! command -v wg >/dev/null || ! command -v nft >/dev/null; then
    dnf -q install -y wireguard-tools nftables >/dev/null
fi
install -d -m 700 /etc/wireguard
key=/etc/wireguard/atlas-gateway.key
if [[ ! -s "$key" ]]; then
    # Preserve the identity if the gateway has already been configured.
    if [[ -s /etc/wireguard/atlaswg.conf ]]; then
        awk '/^PrivateKey = / {print $3; exit}' /etc/wireguard/atlaswg.conf > "$key"
    else
        wg genkey > "$key"
    fi
fi
chmod 600 "$key"
wg pubkey < "$key" > /etc/wireguard/atlas-gateway.public
cat /etc/wireguard/atlas-gateway.public
