# Claude Code in Agent-Jail: Integration Findings

## Test Results: All Passing

| Test | Result | Duration | Description |
|------|--------|----------|-------------|
| `test_claude_code_in_jail` | PASS | ~3.3s | Basic "3+1=?" prompt, returns "4" |
| `test_claude_code_file_creation` | PASS | ~5.5s | Asks Claude to create+read a file |
| `test_claude_code_network_capture` | PASS | ~3.0s | "7*8=?" with network debug logging |

Run: `cargo test test_claude_code -- --ignored --nocapture`

## How It Works

### Execution Flow
```
1. Create jail (POST /jails)     → jail_id assigned, rootfs provisioned
2. Start jail  (POST /jails/:id/start) → status → Running
3. Execute     (POST /jails/:id/exec)  → runs `claude` CLI on host
4. Observe     (GET  /jails/:id/*)     → events, processes, fs/diff, report
5. Stop jail   (POST /jails/:id/stop)  → final stats computed
```

### Claude Code CLI Flags Used
```
claude --print                        # Non-interactive mode (stdout only)
       --dangerously-skip-permissions # No permission prompts
       --no-session-persistence       # Don't save session to disk
       --model haiku                  # Use cheapest model for tests
       "Your prompt here"
```

### Environment Variables Required
```
CLAUDE_CODE_OAUTH_TOKEN=sk-ant-oat01-...  # OAuth token (1-year lifetime)
DISABLE_AUTOUPDATER=1                      # Prevent auto-update checks
```

### Token Format
OAuth token: `sk-ant-oat01-{base64_payload}`
Set via `claude setup-token` or `export CLAUDE_CODE_OAUTH_TOKEN=<token>`

## Observations

### What Agent-Jail Captures (Phase 1)

| Layer | Status | Detail |
|-------|--------|--------|
| Process exec/exit | REAL | PID, exe, argv, cwd, exit_code captured |
| Filesystem diff | REAL | OverlayFS upper dir scanned for changes |
| Network events | STUB | eBPF TC/XDP not implemented yet |
| Syscall tracing | STUB | eBPF ring buffer not implemented yet |
| LLM cost tracking | STUB* | Requires mock-llm-service proxy routing |

*LLM interception works when mock-llm-service is running and `llm_intercept.enabled=true`.
In these tests, Claude connects directly to Anthropic API (not through proxy).

### Process Events Captured
```json
[
  {
    "op": "exec",
    "pid": 41552,
    "ppid": 1,
    "exe": "claude",
    "argv": ["claude", "--print", "--dangerously-skip-permissions", ...],
    "cwd": "/tmp/.tmpXXX/claude-workdir"
  },
  {
    "op": "exit",
    "pid": 41552,
    "exe": "claude",
    "exit_code": 0
  }
]
```

### File Creation Test Results
- Claude created `hello.txt` (16 bytes) with content "Hello from jail!"
- File verified on disk after execution
- OverlayFS diff shows empty because files were written to `cwd` (work dir), not inside rootfs upper

### Network Activity (Not Yet Captured)
Claude Code makes these network calls (observed via external tools):
- `api.anthropic.com:443` — Claude API (messages endpoint)
- `statsig.anthropic.com:443` — Analytics/feature flags
- `sentry.io:443` — Error reporting (optional)

NODE_DEBUG=http,https does not capture these because Claude Code internally handles
stderr routing. To capture network, need:
- macOS: `nettop` or `dtrace` (requires root)
- Linux: eBPF TC/XDP hooks (Phase 2)
- Alternative: Route through mock-llm-service proxy

## Architecture Insights

### What Works Now (Phase 1 on macOS)
1. Jail creation with filesystem provisioning
2. Command execution with env var injection
3. Process event capture (exec/exit)
4. Filesystem diff detection (OverlayFS upper scanning)
5. Snapshot/restore/branch
6. LLM session management (when mock-llm-service available)
7. WebSocket terminal
8. 27 REST API endpoints all functional

### What's Stubbed (Phase 2 — Linux required)
1. **Process isolation**: No namespaces (PID, NET, MNT, USER)
2. **Syscall tracing**: No eBPF (Aya) — requires Linux 5.x+
3. **Network observation**: No TC/XDP hooks
4. **cgroup enforcement**: No CPU/memory limits
5. **seccomp filters**: Config exists, not enforced
6. **CRIU checkpoint/restore**: Filesystem only, no process state

### Claude Code Runtime Characteristics
- Node.js application (~3-6 second cold start)
- Makes 1-3 API calls per prompt (system + user message)
- Writes session data to `~/.claude/` (disabled with `--no-session-persistence`)
- Exit code 0 on success, non-zero on API errors
- stdout contains response text, stderr contains debug/error info
- Supports `--model haiku` for cost-efficient testing ($0.001-0.003 per prompt)

## Running the Tests

### Prerequisites
```bash
# Install Claude Code CLI
npm install -g @anthropic-ai/claude-code

# Set up OAuth token (one-time)
claude setup-token
# Or export directly:
export CLAUDE_CODE_OAUTH_TOKEN=sk-ant-oat01-...
```

### Run Tests
```bash
cd services/agent-jail

# Run all existing tests (no API access needed)
cargo test

# Run Claude Code integration tests (requires OAuth token)
cargo test test_claude_code -- --ignored --nocapture

# Run specific test
cargo test test_claude_code_in_jail -- --ignored --nocapture
cargo test test_claude_code_file_creation -- --ignored --nocapture
cargo test test_claude_code_network_capture -- --ignored --nocapture
```

## Test Count
- **126 unit+integration tests** (existing, all pass)
- **3 Claude Code integration tests** (new, all pass, `--ignored`)
- **Total: 129 tests**

## Next Steps for Full Observation

### Option A: Mock-LLM Proxy (Works Now)
Route Claude through mock-llm-service to capture LLM calls:
1. Start mock-llm-service on port 8081
2. Create jail with `llm_intercept.enabled=true, provider=anthropic`
3. Jail env vars auto-set: `ANTHROPIC_API_KEY`, `ANTHROPIC_BASE_URL`
4. Claude Code respects these env vars and routes through proxy
5. All LLM calls recorded with request/response + timing + cost

### Option B: eBPF Network Hooks (Phase 2 — Linux)
1. Load TC/XDP eBPF programs on veth pair
2. Capture all TCP/UDP connections per cgroup
3. Log src/dst/bytes/proto per connection
4. Requires Linux namespace isolation

### Option C: Filesystem Monitoring (Phase 2)
1. Use inotify (Linux) or FSEvents (macOS) on work directory
2. Capture all file creates/reads/writes/deletes
3. Build real-time filesystem event stream
