#!/bin/bash
# Deploy the AdaptixC2 stealth test stack on the Shanghai host (run on the host, bash):
#   bash /opt/adaptix-stealth/AdaptixC2-Workspace/build/stealth/deploy-sh.sh
# Clones/updates the workspace, builds the builder image (Tencent apt mirror), then starts
# the detached container "adaptix-stealth" (host network) running run-stack.sh.
set -euo pipefail
export https_proxy=${https_proxy:-http://127.0.0.1:7899} http_proxy=${http_proxy:-http://127.0.0.1:7899}
ROOT=/opt/adaptix-stealth
CHAIN_CONTRACT=${CHAIN_CONTRACT:-0xa406125C6dd1Da603fdE62ca4cAA193577712c55}
CHAIN_RPC=${CHAIN_RPC:-https://ethereum-sepolia-rpc.publicnode.com}
CHAIN_ID=${CHAIN_ID:-11155111}
TOR_PROXY=${TOR_PROXY:-127.0.0.1:7899}
mkdir -p "$ROOT/data"
if [ ! -f "$ROOT/data/ts_password" ]; then openssl rand -hex 16 > "$ROOT/data/ts_password"; chmod 600 "$ROOT/data/ts_password"; fi
cd "$ROOT"
if [ "${SKIP_GIT:-0}" = "1" ]; then echo "skip git pull (bundle install)"; cd AdaptixC2-Workspace; elif [ -d AdaptixC2-Workspace/.git ]; then
  cd AdaptixC2-Workspace && git fetch -q origin && git checkout -q feature/stealth-gopher-first && git reset -q --hard origin/feature/stealth-gopher-first
else
  git clone -q -b feature/stealth-gopher-first https://github.com/ByebeDoggy/AdaptixC2-Workspace.git && cd AdaptixC2-Workspace
fi
[ "${SKIP_GIT:-0}" = "1" ] || { git submodule sync -q AdaptixC2 && git submodule update -q --init AdaptixC2; }
echo "workspace $(git log -1 --format=%h) / AdaptixC2 $(git -C AdaptixC2 log -1 --format=%h)"
sed -i "s/$//" build/stealth/Dockerfile build/stealth/run-stack.sh   # CRLF breaks Dockerfile line continuations
docker image inspect adaptix-builder:1.25.4 >/dev/null 2>&1 || docker build -q --network host --build-arg APT_MIRROR=mirrors.tencent.com --build-arg HTTP_PROXY="$http_proxy" --build-arg HTTPS_PROXY="$https_proxy" --build-arg NO_PROXY="localhost,127.0.0.1,mirrors.tencent.com,.tencent.com,.aliyun.com" -t adaptix-builder:1.25.4 -f build/stealth/Dockerfile build/stealth
sed -i 's/\r$//' build/stealth/run-stack.sh
docker rm -f adaptix-stealth >/dev/null 2>&1 || true
docker run -d --name adaptix-stealth --network host --restart unless-stopped \
  -v "$ROOT/AdaptixC2-Workspace:/w" -v "$ROOT/data:/data" \
  -e TS_PASSWORD="$(cat "$ROOT/data/ts_password")" -e TOR_PROXY="$TOR_PROXY" \
  -e CHAIN_CONTRACT="$CHAIN_CONTRACT" -e CHAIN_RPC="$CHAIN_RPC" -e CHAIN_ID="$CHAIN_ID" \
  -e KHARON="${KHARON:-0}" \
  adaptix-builder:1.25.4 bash /w/build/stealth/run-stack.sh >/dev/null
echo "container adaptix-stealth started; logs: docker logs -f adaptix-stealth"
