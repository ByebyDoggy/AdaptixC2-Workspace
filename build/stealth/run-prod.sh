#!/bin/bash
# Production stack for a dedicated AdaptixC2 Tor server (HK, direct Internet — no proxy):
#   - teamserver with the gopher extenders, HTTPS API on 0.0.0.0:${API_PORT:-4321}
#   - GopherTCP listener "tor1" in tor_mode=managed (tor publishes the onion service)
# Required env: TS_PASSWORD
# Optional: API_PORT=4321 ONION_PORT=4444 KHARON=0
set -uo pipefail
export PATH=/usr/local/go/bin:$PATH GOEXPERIMENT=jsonv2,greenteagc GOPROXY=${GOPROXY:-https://goproxy.cn,direct}
S=/w/AdaptixC2/AdaptixServer
D=/data
TS=$D/ts
API_PORT=${API_PORT:-4321}
ONION_PORT=${ONION_PORT:-4444}
LOG=$TS/ts.log
API=https://127.0.0.1:$API_PORT/endpoint
mkdir -p "$D/bin" "$TS"
log() { echo "[$(date +%H:%M:%S)] $*"; }

build() {
  log "building plugins + teamserver"
  cd "$S"
  make -C extenders/gopher_listener_tcp >/dev/null 2>&1 && cp extenders/gopher_listener_tcp/dist/*.so extenders/gopher_listener_tcp/
  (cd extenders/gopher_agent && go build -buildmode=plugin -ldflags="-s -w" -o agent_gopher.so pl_main.go pl_utils.go)
  [ "${KHARON:-0}" = "1" ] && { make -C extenders/listener_kharon_http >/dev/null 2>&1 && cp extenders/listener_kharon_http/dist/*.so extenders/listener_kharon_http/; make -C extenders/agent_kharon plugin >/dev/null 2>&1 && cp extenders/agent_kharon/dist/agent_kharon.so extenders/agent_kharon/; }
  go build -buildvcs=false -ldflags="-s -w" -o "$D/bin/adaptixserver" .
}

write_profile() {
  python3 - <<'PY'
import os, re
s = open('/w/AdaptixC2/AdaptixServer/profile.yaml').read()
s = re.sub(r'\n    - "extenders/[^"]+"', '', s)
ext = '    - "extenders/gopher_listener_tcp/config.yaml"\n    - "extenders/gopher_agent/config.yaml"\n'
if os.environ.get('KHARON', '0') == '1':
    ext += '    - "extenders/listener_kharon_http/config.yaml"\n    - "extenders/agent_kharon/config.yaml"\n'
s = s.replace('  extenders:\n', '  extenders:\n' + ext)
s = re.sub(r'  interface: "[^"]*"', '  interface: "0.0.0.0"', s)
s = re.sub(r'  port: \d+', '  port: %s' % os.environ.get('API_PORT', '4321'), s, count=1)
s = re.sub(r'  password: "[^"]*"', '  password: "%s"' % os.environ['TS_PASSWORD'], s)
lines = s.splitlines(True)
out, i = [], 0
while i < len(lines):
    if lines[i].strip() == 'operators:':
        out += [lines[i], '    operator1: "%s"' % os.environ['TS_PASSWORD'] + chr(10)]
        i += 1
        while i < len(lines) and lines[i].startswith('    '):
            i += 1
        continue
    out.append(lines[i]); i += 1
s = ''.join(out)
lines = s.splitlines(True)
open('/data/ts/profile.yaml', 'w').write(s)
PY
  cp "$S/404page.html" "$TS/" 2>/dev/null || true
  ln -sfn "$S/extenders" "$TS/extenders"
  [ -f "$TS/server.rsa.crt" ] || openssl req -x509 -nodes -newkey rsa:2048 -subj "/CN=adaptix-tor" -keyout "$TS/server.rsa.key" -out "$TS/server.rsa.crt" -days 3650 >/dev/null 2>&1
}

start_ts() {
  cd "$TS" && (nohup "$D/bin/adaptixserver" -profile profile.yaml >> "$LOG" 2>&1 &)
  for i in $(seq 1 30); do sleep 1; curl -sk -o /dev/null "$API/../" 2>/dev/null && break; done
  log "teamserver pid $(pgrep -f "$D/bin/adaptixserver" | head -1); plugin errors: $(grep -ci 'failed to open plugin' "$LOG" 2>/dev/null || echo 0)"
}

login() { TOKEN=$(curl -sk -X POST "$API/login" -H 'Content-Type: application/json' -d "{\"password\":\"$TS_PASSWORD\"}" | python3 -c 'import sys,json;print(json.load(sys.stdin)["access_token"])' 2>/dev/null); [ -n "${TOKEN:-}" ]; }
api() { curl -sk -X "$1" "$API$2" -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' ${3:+--data "$3"}; }

ensure_listener() {
  login || { log "login failed"; return 1; }
  if api GET /listener/list | python3 -c 'import sys,json;sys.exit(0 if any(l["l_name"]=="tor1" for l in json.load(sys.stdin)) else 1)'; then
    log "listener tor1 already exists"
  else
    CFG=$(ONION_PORT="$ONION_PORT" python3 -c 'import json,os;print(json.dumps({"name":"tor1","type":"GopherTCP","config":json.dumps({"host_bind":"127.0.0.1","port_bind":int(os.environ["ONION_PORT"]),"callback_addresses":"placeholder:"+os.environ["ONION_PORT"],"encrypt_key":"00112233445566778899aabbccddeeff","tcp_banner":"","timeout":60,"tor_mode":"managed"})}))')
    log "creating listener tor1 (tor_mode=managed, direct Tor)"
    api POST /listener/create "$CFG" | head -c 200; echo
  fi
  for i in $(seq 1 60); do
    ONION=$(api GET /listener/list | python3 -c 'import sys,json;r=[l for l in json.load(sys.stdin) if l["l_name"]=="tor1"];a=r[0]["l_agent_addr"] if r else "";print(a.split(":")[0] if ".onion" in a else "")' 2>/dev/null)
    [ -n "$ONION" ] && break
    sleep 3
  done
  [ -n "$ONION" ] || { log "no onion yet; tor log:"; tail -5 "$TS"/data/listener/tor-tor1/tor.log "$TS"/data/listener/tor-tor1/tor.stderr 2>/dev/null; return 1; }
  echo "$ONION" > "$D/onion.txt"
  log "onion: $ONION:$ONION_PORT"
}

for v in TS_PASSWORD; do [ -n "${!v:-}" ] || { echo "missing env $v"; exit 1; }; done
[ -x "$D/bin/adaptixserver" ] || build
write_profile
start_ts
ensure_listener || true
log "server up; supervisor loop"
while true; do
  pgrep -f "$D/bin/adaptixserver" >/dev/null || { log "teamserver died; restarting"; start_ts; ensure_listener || true; }
  sleep 15
done
