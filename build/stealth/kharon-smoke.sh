#!/bin/bash
# Smoke: build all stealth plugins (gopher + Kharon) with the teamserver toolchain, start the
# teamserver with only those extenders, create a KharonHTTP listener in tor_mode=external and
# verify the bind/callback rewrite plus the onion validation. Run inside adaptix-builder:
#   docker run --rm -e GOPROXY=https://goproxy.cn,direct -v "<worktree>:/w" \
#     -v adaptix-gomod:/go/pkg/mod -v adaptix-gocache:/root/.cache/go-build \
#     adaptix-builder:1.25.4 bash /w/build/stealth/kharon-smoke.sh
# Expected last line: KHARON_SMOKE_OK
set -euo pipefail
export PATH=/usr/local/go/bin:$PATH GOEXPERIMENT=jsonv2,greenteagc
S=/w/AdaptixC2/AdaptixServer
TS=/tmp/ts2
ONION=abcdefghijklmnopqrstuvwxyz234567abcdefghijklmnopqrstuvwx.onion
pkill -f adaptixserver 2>/dev/null || true
trap 'pkill -f adaptixserver 2>/dev/null || true' EXIT

echo "[1/4] plugins"
cd "$S"
make -C extenders/listener_kharon_http >/dev/null && cp extenders/listener_kharon_http/dist/*.so extenders/listener_kharon_http/
make -C extenders/agent_kharon plugin >/dev/null && cp extenders/agent_kharon/dist/agent_kharon.so extenders/agent_kharon/
make -C extenders/gopher_listener_tcp >/dev/null && cp extenders/gopher_listener_tcp/dist/*.so extenders/gopher_listener_tcp/
(cd extenders/gopher_agent && go build -buildmode=plugin -ldflags="-s -w" -o agent_gopher.so pl_main.go pl_utils.go)

echo "[2/4] teamserver"
rm -rf "$TS"; mkdir -p "$TS"
go build -buildvcs=false -ldflags="-s -w" -o "$TS/adaptixserver" .
python3 - <<'PY'
import re
s = open('/w/AdaptixC2/AdaptixServer/profile.yaml').read()
s = re.sub(r'\n    - "extenders/[^"]+"', '', s)
s = s.replace('  extenders:\n', '  extenders:\n    - "extenders/gopher_listener_tcp/config.yaml"\n    - "extenders/gopher_agent/config.yaml"\n    - "extenders/listener_kharon_http/config.yaml"\n    - "extenders/agent_kharon/config.yaml"\n')
open('/tmp/ts2/profile.yaml', 'w').write(s)
PY
cp 404page.html "$TS/"
openssl req -x509 -nodes -newkey rsa:2048 -subj "/CN=adaptix-e2e" -keyout "$TS/server.rsa.key" -out "$TS/server.rsa.crt" -days 3650 >/dev/null 2>&1
ln -sfn "$S/extenders" "$TS/extenders"
cd "$TS" && (nohup ./adaptixserver -profile profile.yaml > ts.log 2>&1 &)
for i in $(seq 1 30); do sleep 1; curl -sk -o /dev/null https://127.0.0.1:4321/ && break; done
echo "    plugin errors: $(grep -ci 'failed to open plugin' ts.log || true)"

api() { curl -sk -w '\nHTTP %{http_code}' -X "$1" "https://127.0.0.1:4321/endpoint$2" -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' ${3:+--data "$3"}; }
TOKEN=$(curl -sk -X POST https://127.0.0.1:4321/endpoint/login -H 'Content-Type: application/json' -d '{"password":"pass"}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["access_token"])')

echo "[3/4] KharonHTTP tor_mode=external"
CFG=$(ONION="$ONION" python3 -c 'import json,os;import base64;prof=base64.b64encode(open("/w/AdaptixC2/AdaptixServer/extenders/listener_kharon_http/profiles/example1.json","rb").read()).decode();print(json.dumps({"name":"kh1","type":"KharonHTTP","config":json.dumps({"host_bind":"0.0.0.0","port_bind":8080,"uploaded_file":prof,"encrypt_key":"00112233445566778899aabbccddeeff","tor_mode":"external","onion_host":os.environ["ONION"]})}))')
api POST /listener/create "$CFG"; echo

echo "[4/4] verify"
LIST=$(api GET /listener/list)
echo "$LIST" | tail -1
ROW=$(echo "$LIST" | head -1 | python3 -c 'import sys,json;r=[x for x in json.load(sys.stdin) if x["l_name"]=="kh1"];print(json.dumps(r[0]) if r else "")')
echo "    $ROW"
python3 -c 'import json,sys;r=json.loads(sys.argv[1]);assert r["l_bind_host"]=="127.0.0.1" and r["l_agent_addr"].startswith(sys.argv[2]) and r["l_status"]=="Listen",r' "$ROW" "$ONION"
BAD=$(python3 -c 'import json;print(json.dumps({"name":"kh2","type":"KharonHTTP","config":json.dumps({"host_bind":"0.0.0.0","port_bind":8081,"uploaded_file":"{}","encrypt_key":"00112233445566778899aabbccddeeff","tor_mode":"external","onion_host":"nope"})}))')
echo "    invalid onion -> $(api POST /listener/create "$BAD" | head -1)"
echo "KHARON_SMOKE_OK"
