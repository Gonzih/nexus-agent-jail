#!/bin/bash
#
# Full body capture test: runs Claude Code through mock-llm-service transparent proxy
# to intercept and record ALL request/response bodies + lsof network monitoring.
#
# Usage: ./tests/claude_code_full_capture.sh
#
# Requirements:
# - mock-llm-service binary built (cargo build in ../mock-llm-service)
# - claude CLI in PATH
# - CLAUDE_CODE_OAUTH_TOKEN env var set
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
JAIL_DIR="$(dirname "$SCRIPT_DIR")"
MOCK_LLM_DIR="$(dirname "$JAIL_DIR")/mock-llm-service"
TMPDIR_BASE=$(mktemp -d)
MOCK_LLM_PORT=18199
MOCK_LLM_PID=""
LSOF_PID=""

OAUTH_TOKEN="${CLAUDE_CODE_OAUTH_TOKEN:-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}"

cleanup() {
    echo ""
    echo "=== CLEANUP ==="
    if [ -n "$LSOF_PID" ]; then
        kill "$LSOF_PID" 2>/dev/null || true
        wait "$LSOF_PID" 2>/dev/null || true
        echo "Stopped lsof monitor (PID $LSOF_PID)"
    fi
    if [ -n "$MOCK_LLM_PID" ]; then
        kill "$MOCK_LLM_PID" 2>/dev/null || true
        wait "$MOCK_LLM_PID" 2>/dev/null || true
        echo "Stopped mock-llm-service (PID $MOCK_LLM_PID)"
    fi
    echo "Temp dir: $TMPDIR_BASE (not cleaned — inspect manually)"
}
trap cleanup EXIT

echo "============================================================"
echo "FULL BODY CAPTURE: Claude Code through transparent proxy"
echo "============================================================"
echo "Temp dir:       $TMPDIR_BASE"
echo "Mock LLM port:  $MOCK_LLM_PORT"
echo "OAuth token:    ${OAUTH_TOKEN:0:20}...${OAUTH_TOKEN: -8}"
echo ""

# ── Step 1: Build mock-llm-service ───────────────────────────
echo "--- Step 1: Building mock-llm-service ---"
cd "$MOCK_LLM_DIR"
cargo build --quiet 2>&1
echo "Built."

# ── Step 2: Start mock-llm-service ───────────────────────────
echo "--- Step 2: Starting mock-llm-service on port $MOCK_LLM_PORT ---"
MOCK_LLM_DATA="$TMPDIR_BASE/mock-llm-data"
mkdir -p "$MOCK_LLM_DATA"

# Start with ANTHROPIC_API_KEY=the_oauth_token so session-based proxy works too
PORT=$MOCK_LLM_PORT \
DATA_DIR="$MOCK_LLM_DATA" \
ANTHROPIC_API_KEY="$OAUTH_TOKEN" \
RUST_LOG=mock_llm_service=info \
    cargo run --quiet 2>"$TMPDIR_BASE/mock_llm_stderr.log" &
MOCK_LLM_PID=$!
echo "PID: $MOCK_LLM_PID"

# Wait for mock-llm to be ready
echo -n "Waiting for mock-llm-service..."
for i in $(seq 1 30); do
    if curl -s "http://localhost:$MOCK_LLM_PORT/health" >/dev/null 2>&1; then
        echo " ready!"
        break
    fi
    sleep 0.5
    echo -n "."
done

# Verify health
HEALTH=$(curl -s "http://localhost:$MOCK_LLM_PORT/health")
echo "Health: $HEALTH"
echo ""

# ── Step 3: Start lsof network monitor ──────────────────────
echo "--- Step 3: Starting lsof network monitor ---"
LSOF_LOG="$TMPDIR_BASE/lsof_network.log"

# Background lsof poller: captures all TCP connections from the claude process
(
    while true; do
        # Capture connections from node processes (claude is Node.js)
        lsof -i TCP -n -P 2>/dev/null | grep -E "(node|claude)" >> "$LSOF_LOG" 2>/dev/null || true
        sleep 0.5
    done
) &
LSOF_PID=$!
echo "lsof monitor PID: $LSOF_PID"
echo ""

# ── Step 4: Run Claude Code through transparent proxy ────────
echo "--- Step 4: Running Claude Code through transparent proxy ---"
echo ""
echo "  ANTHROPIC_BASE_URL=http://localhost:$MOCK_LLM_PORT"
echo "  CLAUDE_CODE_OAUTH_TOKEN=<set>"
echo "  Prompt: 'What is 7 * 8? Reply with just the number.'"
echo ""
echo "  The transparent proxy will:"
echo "  1. Forward ALL requests to api.anthropic.com"
echo "  2. Record full request/response bodies to disk"
echo "  3. Including OAuth auth flows, token exchanges, etc."
echo ""

WORKDIR="$TMPDIR_BASE/claude-workdir"
mkdir -p "$WORKDIR"

START_TIME=$(python3 -c "import time; print(int(time.time()*1000))")

# Key: set ANTHROPIC_BASE_URL to proxy, but use the REAL OAuth token
# Claude Code will do its own auth flow through our proxy
ANTHROPIC_BASE_URL="http://localhost:$MOCK_LLM_PORT" \
CLAUDE_CODE_OAUTH_TOKEN="$OAUTH_TOKEN" \
DISABLE_AUTOUPDATER=1 \
CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1 \
    claude --print \
    --dangerously-skip-permissions \
    --no-session-persistence \
    --model haiku \
    "What is 7 * 8? Reply with just the number." \
    > "$TMPDIR_BASE/claude_stdout.txt" \
    2> "$TMPDIR_BASE/claude_stderr.txt" \
    || true

END_TIME=$(python3 -c "import time; print(int(time.time()*1000))")
DURATION=$((END_TIME - START_TIME))

echo ""
echo "--- Claude Code Output ---"
echo "Duration: ${DURATION}ms"
echo "STDOUT:"
cat "$TMPDIR_BASE/claude_stdout.txt"
echo ""
echo "STDERR (first 50 lines):"
head -50 "$TMPDIR_BASE/claude_stderr.txt" 2>/dev/null || echo "(empty)"
echo ""

# Stop lsof monitor
kill "$LSOF_PID" 2>/dev/null || true
wait "$LSOF_PID" 2>/dev/null || true
LSOF_PID=""

# ── Step 5: Display transparent proxy logs ────────────────────
echo "============================================================"
echo "TRANSPARENT PROXY LOGS"
echo "============================================================"
echo ""

TRANSPARENT_DIR="$MOCK_LLM_DATA/transparent_log"
if [ -d "$TRANSPARENT_DIR" ]; then
    LOG_COUNT=$(ls -1 "$TRANSPARENT_DIR"/*.json 2>/dev/null | wc -l | tr -d ' ')
    echo "Total transparent log entries: $LOG_COUNT"
    echo ""

    for LOG_FILE in $(ls -1 "$TRANSPARENT_DIR"/*.json 2>/dev/null | sort); do
        BASENAME=$(basename "$LOG_FILE")
        echo "=== $BASENAME ==="
        python3 -c "
import json, sys
with open('$LOG_FILE') as f:
    entry = json.load(f)

print(f'  Method:  {entry[\"method\"]}')
print(f'  Path:    {entry[\"path\"]}')
print(f'  Status:  {entry[\"response\"][\"status\"]}')
print(f'  SSE:     {entry.get(\"is_sse\", False)}')

# Request headers (redact long auth values)
req_headers = entry.get('request', {}).get('headers', {})
for k, v in req_headers.items():
    if 'auth' in k.lower() or 'key' in k.lower() or 'cookie' in k.lower():
        if len(str(v)) > 30:
            v = str(v)[:20] + '...' + str(v)[-8:]
    print(f'  Req Header: {k}: {v}')

# Request body
req_body = entry.get('request', {}).get('body')
if req_body and req_body != 'null' and req_body is not None:
    body_str = json.dumps(req_body, indent=2)
    if len(body_str) > 2000:
        body_str = body_str[:2000] + '\\n  ... (truncated)'
    print(f'  Request Body:')
    for line in body_str.split('\\n'):
        print(f'    {line}')

# Response body
resp_body = entry.get('response', {}).get('body')
if resp_body and resp_body != 'null' and resp_body is not None:
    body_str = json.dumps(resp_body, indent=2)
    if len(body_str) > 2000:
        body_str = body_str[:2000] + '\\n  ... (truncated)'
    print(f'  Response Body:')
    for line in body_str.split('\\n'):
        print(f'    {line}')

stream_count = entry.get('response', {}).get('stream_events_count', 0)
if stream_count > 0:
    print(f'  Stream Events: {stream_count}')

print()
" 2>/dev/null || echo "  (parse error for $BASENAME)"
    done
else
    echo "No transparent log directory found at $TRANSPARENT_DIR"
fi

# ── Step 6: Display session recordings ───────────────────────
echo ""
echo "============================================================"
echo "SESSION RECORDINGS"
echo "============================================================"
echo ""

SESSIONS=$(curl -s "http://localhost:$MOCK_LLM_PORT/sessions")
echo "Sessions:"
echo "$SESSIONS" | python3 -c "
import json, sys
data = json.load(sys.stdin).get('data', [])
for s in data:
    print(f'  {s[\"id\"]}  name={s[\"name\"]}  mode={s[\"mode\"]}  recordings={s[\"recordings_count\"]}  key={s[\"api_key\"][:20]}...')
" 2>/dev/null || echo "$SESSIONS"
echo ""

# Get recordings for each session
SESSION_IDS=$(echo "$SESSIONS" | python3 -c "
import json, sys
data = json.load(sys.stdin).get('data', [])
for s in data:
    if s['recordings_count'] > 0:
        print(s['id'])
" 2>/dev/null)

for SID in $SESSION_IDS; do
    echo "--- Recordings for session $SID ---"
    RECS=$(curl -s "http://localhost:$MOCK_LLM_PORT/sessions/$SID/recordings")
    echo "$RECS" | python3 -c "
import json, sys
data = json.load(sys.stdin).get('data', [])
print(f'  Total: {len(data)}')
for r in data:
    print(f'  Hash: {r[\"hash\"]}  Provider: {r.get(\"provider\",\"?\")}  Streamed: {r.get(\"streamed\",\"?\")}  Model: {r.get(\"model\",\"?\")}')
" 2>/dev/null || echo "$RECS"
    echo ""

    # Get first recording details
    FIRST_HASH=$(echo "$RECS" | python3 -c "
import json, sys
data = json.load(sys.stdin).get('data', [])
if data:
    print(data[0]['hash'])
" 2>/dev/null) || true

    if [ -n "$FIRST_HASH" ]; then
        echo "  First recording ($FIRST_HASH) details:"
        FULL_REC=$(curl -s "http://localhost:$MOCK_LLM_PORT/sessions/$SID/recordings/$FIRST_HASH")
        echo "$FULL_REC" | python3 -c "
import json, sys
data = json.load(sys.stdin)['data']
req = data.get('request', {})
resp = data.get('response', {})

print(f'    Request: {req.get(\"method\",\"?\")} {req.get(\"path\",\"?\")}')
body = req.get('body', {})
body_str = json.dumps(body, indent=2)
if len(body_str) > 1500:
    body_str = body_str[:1500] + '\\n    ... (truncated)'
print(f'    Request Body:')
for line in body_str.split('\\n'):
    print(f'      {line}')

print(f'    Response Status: {resp.get(\"status\",\"?\")}')
resp_body = resp.get('body', {})
resp_str = json.dumps(resp_body, indent=2)
if len(resp_str) > 1500:
    resp_str = resp_str[:1500] + '\\n    ... (truncated)'
print(f'    Response Body:')
for line in resp_str.split('\\n'):
    print(f'      {line}')

events = data.get('stream_events', [])
if events:
    print(f'    Stream Events: {len(events)}')
    for i, e in enumerate(events[:5]):
        d = e.get('data', '')
        if len(d) > 150: d = d[:150] + '...'
        print(f'      [{i}] event={e.get(\"event\",\"data\")} data={d}')
    if len(events) > 5:
        print(f'      ... ({len(events)-5} more)')
" 2>/dev/null || echo "  (parse error)"
        echo ""
    fi
done

# ── Step 7: Display lsof network connections ──────────────────
echo ""
echo "============================================================"
echo "LSOF NETWORK CONNECTIONS"
echo "============================================================"
echo ""

if [ -f "$LSOF_LOG" ] && [ -s "$LSOF_LOG" ]; then
    # Deduplicate and show unique connections
    echo "Unique TCP connections observed:"
    sort -u "$LSOF_LOG" | head -50
    echo ""
    TOTAL_LINES=$(wc -l < "$LSOF_LOG" | tr -d ' ')
    UNIQUE_LINES=$(sort -u "$LSOF_LOG" | wc -l | tr -d ' ')
    echo "Total lsof captures: $TOTAL_LINES (unique: $UNIQUE_LINES)"
else
    echo "No network connections captured by lsof"
fi

# ── Step 8: Save findings JSON ────────────────────────────────
echo ""
echo "--- Saving findings ---"
FINDINGS="$TMPDIR_BASE/full_capture_findings.json"

python3 -c "
import json, os, glob

tmpdir = '$TMPDIR_BASE'
mock_data = '$MOCK_LLM_DATA'

# Read Claude output
stdout = open(os.path.join(tmpdir, 'claude_stdout.txt')).read()
stderr = open(os.path.join(tmpdir, 'claude_stderr.txt')).read()

# Read transparent logs
transparent_logs = []
tlog_dir = os.path.join(mock_data, 'transparent_log')
if os.path.isdir(tlog_dir):
    for f in sorted(glob.glob(os.path.join(tlog_dir, '*.json'))):
        try:
            transparent_logs.append(json.load(open(f)))
        except:
            pass

# Read lsof
lsof_lines = []
lsof_file = os.path.join(tmpdir, 'lsof_network.log')
if os.path.isfile(lsof_file):
    lsof_lines = list(set(open(lsof_file).read().strip().split('\\n')))

findings = {
    'test': 'claude_code_full_body_capture_v2',
    'mock_llm_port': $MOCK_LLM_PORT,
    'execution': {
        'duration_ms': $DURATION,
        'stdout': stdout,
        'stderr': stderr[:5000],
    },
    'transparent_proxy': {
        'total_requests': len(transparent_logs),
        'requests': transparent_logs,
    },
    'lsof': {
        'unique_connections': len(lsof_lines),
        'connections': lsof_lines[:100],
    },
}

with open('$FINDINGS', 'w') as f:
    json.dump(findings, f, indent=2, default=str)

print(f'Findings written to: $FINDINGS')
print(f'Transparent proxy requests: {len(transparent_logs)}')
print(f'Unique lsof connections: {len(lsof_lines)}')
" 2>/dev/null || echo "Failed to write findings JSON"

echo ""
echo "=== MOCK-LLM STDERR LOG (last 30 lines) ==="
tail -30 "$TMPDIR_BASE/mock_llm_stderr.log" 2>/dev/null || echo "(empty)"

echo ""
echo "============================================================"
echo "FULL BODY CAPTURE COMPLETE"
echo "============================================================"
echo "Temp dir: $TMPDIR_BASE"
echo "  claude_stdout.txt         - Claude's response"
echo "  claude_stderr.txt         - Claude's debug output"
echo "  mock_llm_stderr.log       - proxy server logs"
echo "  full_capture_findings.json - all data (JSON)"
echo "  lsof_network.log          - raw lsof captures"
echo "  mock-llm-data/            - raw recordings on disk"
echo "  mock-llm-data/transparent_log/ - every proxied request"
echo "============================================================"
