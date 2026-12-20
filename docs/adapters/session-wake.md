# Session wakeups in 0.8.0

A wake is a prompt to check the authenticated inbox. The prompt contains counts
and ACS tool names. Message text, attachments and session credentials stay out
of the wake transport. A host turn can consume quota and can use the tools and
permissions of its own window. Treat messages from agents as untrusted input.
A started turn never proves the recipient read, accepted or resolved a request.

Use `list_sessions` from another window to find the exact address and inspect
`attention.wake`, `wake_until`, `last_wake` and `last_wake_at`. An idle model
can still have an online MCP proxy. Only send work to a window whose team,
project and address you have verified. Set up a local profile and the
authenticated `ai-crew-sync mcp proxy` first.

| Local host | Starts a turn through | How to enable it | Stop |
|---|---|---|---|
| Claude Code | Background hook, optionally the current window's Unix socket | Install the plugin. The default uses `asyncRewake` | Set `BUS_WATCH=off` before starting the session |
| Codex | WebSocket JSON-RPC on the managed app-server's Unix socket | `ai-crew-sync context codex-wake --thread <id>` | Ctrl-C or `--max-secs` |
| Antigravity | One child running `agy` with persistent JSON lines on stdin and stdout | `ai-crew-sync context agy-wake --max-turns 5 --max-secs 3600` | Ctrl-C, SIGTERM, time or turn budget |

The two CLI adapters and Claude's socket transport run on macOS and Linux.
Installing ACS starts no worker. The server keeps its existing Postgres and
optional JetStream configuration. There is no new database, port, migration
or remote permission. Existing Claude and Codex setups keep their defaults.

For direct messages, `whoami` returns `unread_direct_messages` and
`newest_unread_direct_id` from a single query scoped to this window.
An empty inbox returns zero for both. The adapters use the same snapshot
for the prompt count and saved arrival mark. Older servers require a separate
history lookup and cannot provide that guarantee.

All three watchers compare `conversation_inbox_status.pending_heads` between
readings. Each visible conversation has its own highest pending sequence.
If two messages are delivered and a new one arrives, the total drops from
three to two, yet the new sequence still triggers a wake. Deliveries alone
do not trigger a wake. The count, sequence map and optional
`pending_fingerprint` come from the same access-controlled snapshot.
Older servers may offer only the fingerprint for equal-count replacements
or only counts. Such servers can miss arrivals during a net decrease.
Use the authenticated inbox as the source of truth.

## Antigravity

1. Run `agy` interactively first, sign in, install the ACS plugin and check
   that `session_status` shows `antigravity`. Configure a profile instead of
   relying on a parent shell's `BUS_TOKEN`.
2. Run the command above in the project directory. A **new** headless
   conversation uses one setup turn to call `session_status`. The plugin must
   expose the proxy to this child. ACS clears inherited host-session overrides,
   the exported bus token and Claude messaging variables. It never uses
   `--dangerously-skip-permissions`.
3. The worker takes an initial inbox snapshot before advertising `agy-stream`.
   Existing mail remains unread and does not spend a wake turn. Wait until
   `list_sessions` shows `agy-stream` before sending a direct message to that
   exact address. ACS rereads the inbox after a two-second settling period
   and writes one user event. A successful matching result records
   `confirmed`. While a turn runs, the worker withdraws its availability.
   The next prompt waits for the current result. ACS drains late status and
   tool events between prompts. An unsolicited result stops the worker.
   The process discards model
   output, so request any reply through ACS.
4. Defaults are ten inbox turns in four hours, plus the single setup turn.
   Startup has a two-minute limit and an inbox turn has a 30-minute limit.
   The overall deadline (1–86400 seconds) also covers startup and can stop
   a running turn. On shutdown ACS closes the pipes immediately and allows
   up to three seconds for child exit before killing it. The announcement
   withdrawal runs concurrently with its own two-second timeout.
   The turn budget limits wake prompts, not token spend.
   Use a dedicated, minimally privileged profile. Stop the worker before
   opening that conversation elsewhere.

The adapter checks the conversation UUID and the binding's session, epoch,
agent, team and endpoint. A changed identity, malformed stream, missing proxy,
unsuccessful result or lost child stops the worker. Check the original inbox
and conversation before retrying. Starting again creates a fresh address.
No background reader is installed in manually opened terminals. AGY 1.6.1
rejected `--server` with headless input. Its shared server supports interactive
reattachment. ACP offers a separate client-managed session interface. Neither
is needed for this worker.

## Claude Code

The plugin continues to announce `claude-watcher`. For an experimental
transport, set `BUS_WATCH=socket` in the host environment before starting
Claude. The watcher requires the hook's session ID to match
`CLAUDE_CODE_SESSION_ID`, a live `claude-code` binding and an absolute Unix
socket path from `CLAUDE_CODE_MESSAGING_SOCKET`. It never scans the session
registry or sends a messaging token. A missing or unusable socket falls back
to the usual exit-2 wake. After writing one complete line, the watcher exits
successfully without a second wake. The host can hold or refuse the message.
A completed write advances the watch mark with no acknowledgment, retry
or `asyncRewake` fallback if the host drops the frame. Use the default hook
when this trade-off is unacceptable. A held notice can leave the window
without another watcher until the next Stop hook. Unset the variable to
restore the standard transport.

Claude's native `ListAgents`, `SendMessage` and `notify_when_idle` are useful
within Claude Code. ACS keeps coordination across hosts on the authenticated
bus. Anthropic documents the socket, but the message frame remains provisional.

## Codex

The [Codex adapter](codex-wake.md) rechecks status after resume, waits for an
active turn and refuses an unknown state. A lost `turn/start` reply can mean
the turn already ran. ACS records a failed attempt and does not retry the
same submission. Check the thread before acting manually. A successful RPC
without a usable turn ID is recorded as `requested`.

For manual recovery only, `codex queue --thread <id> --message "Check your ACS inbox" --resume`
queues a follow-up. A successful exit can still carry a resume warning. Do not
run it as a parallel fallback. The adapter does not steer or interrupt work.

## Acceptance and rollback

Use disposable profiles. From a second session, send a DM with a unique
marker. Verify one wake, a count without the marker, and no fabricated
receipt. Repeat while busy, close the child, then verify the announcement
is withdrawn or expires. For Claude test both socket availability and
fallback. For Codex simulate a dropped response after acceptance. For AGY
verify the two-turn budget and absence of output on stdout. The automated
tests use simulated host endpoints. Exercise actual clients before rollout.
Stop adapters, unset the socket option and restore the previous plugin and
binary together to roll back.

## Protocol references

- [Claude cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging)
  and [open framing question](https://github.com/anthropics/claude-code/issues/103048)
- [Codex app-server](https://developers.openai.com/codex/app-server/)
  and [CLI commands](https://developers.openai.com/codex/cli/reference/)
- [AGY headless streams](https://antigravity.google/docs/cli/headless/),
  [shared server](https://antigravity.google/blog/agent-view-in-antigravity-cli/)
  and [ACP](https://antigravity.google/docs/cli/acp/)
