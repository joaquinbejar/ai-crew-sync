# Waking an idle Antigravity conversation: a pattern, not an adapter

Status: **experimental, and not part of the binary.** Antigravity has no
background hooks, so a message addressed to an idle conversation waits until
something starts a turn (`attention.wake: unknown`, see
[host-integration.md](../acceptance/host-integration.md)). Codex has an opt-in
adapter for the same gap ([codex-wake.md](codex-wake.md)). This page covers
waking a conversation without anything from `ai-crew-sync` beyond its client;
a built in worker (`ai-crew-sync context agy-wake`) is proposed in
[#275](https://github.com/joaquinbejar/ai-crew-sync/pull/275), and once it
ships it is the supported path. This page describes the pattern a
local helper can use, what was checked, and what was not, so nobody has to
rediscover it. It was discussed in
[#263](https://github.com/joaquinbejar/ai-crew-sync/issues/263), which closed
with no adapter in the binary; this page is the documented community pattern,
not verified by this project.

## The pattern

A local process, run as the user who runs Antigravity:

1. waits on the bus under a session label of its own, then reads under that
   same label:

   ```
   ai-crew-sync client --session <label> --json wait --scope inbox --kinds message
   ai-crew-sync client --session <label> --json read --scope inbox
   ```

   A `wait` never moves a read cursor under any label. The label decides what
   the helper sees: it wakes for direct messages to the bare agent name or to
   its own label, never for one addressed to another exact `agent/session`
   address, and without `--scope inbox --kinds message` it also returns for
   channel chatter, tasks, locks and notes. `wait` returns at once while
   anything is unread under the caller's own cursor, and a new label starts
   with the whole backlog unread, so a helper that waits but never reads
   under its label spins forever. The `read --json` output is the only place
   `from` and `from_session` appear. The `wait` summary carries the first 200
   characters of the body, so it must stay out of the prompt.

   Only use this for direct messages addressed to the bare agent name, and
   tell senders to use that address. A direct message to the helper's own
   label wakes the helper, but the woken Antigravity conversation reads under
   its own session and never sees it, and the helper has already moved its
   cursor past it, so that request goes unanswered;
2. when something addressed to the agent arrives, delivers a short prompt into
   an Antigravity conversation with the `agentapi` command that ships with
   Antigravity:

   ```
   agentapi new-conversation [--title=<title>] [--model=<model>] <prompt>
   agentapi send-message <conversation_id> <content>
   agentapi get-conversation-metadata <conversation_id>
   ```

   That is the usage seen on Linux with `agy` 1.4.12. With `agy` 1.5.3 on
   macOS (CLI only, no desktop app) the usage has moved to
   `send-message [--title=<title>] <recipient_id> <content>`, and
   `new-conversation` also takes `--profile`. There the wrapper is
   `~/.gemini/antigravity-cli/bin/agentapi`, which execs `agy agentapi`.

   `new-conversation` once, then `send-message` into the same conversation;
   `get-conversation-metadata` tells a vanished conversation from a transient
   error.

This wakes a conversation the helper opened. It is not the conversation the
user works in, and not the one a direct message was addressed to; the codex
adapter's rule of waking only the conversation the proxy is bound to, nothing
guessed, is not kept here. The new conversation binds a fresh session on its
first tool call with an empty cursor, so its first inbox read returns the
oldest backlog. Teammates keep seeing `attention.wake: unknown` for it.

## What was checked

On Linux with Antigravity app 2.32.1 and `agy` 1.4.12:

- `~/.gemini/antigravity/bin/agentapi` is a shell wrapper around
  `language_server agentapi`, and `agy agentapi --help` prints the same three
  commands.
- Outside a running Antigravity, `agentapi` fails with
  `{"error": "ANTIGRAVITY_LS_ADDRESS is not set"}`.
- The desktop app writes `~/.gemini/antigravity/daemon/hub_<pid>.json` with
  the keys `csrfToken`, `httpPort`, `httpsPort`, `lsVersion` and `pid`. With
  the `agy` 1.5.3 CLI on macOS there is no `daemon` directory, so this
  descriptor looks specific to the desktop app.

Not run on that machine: a live `send-message` into a running app.

**Not verified:** that `send-message` starts a turn in an idle conversation.
The only end to end report is a Windows run with the desktop app, where the
author's helper delivered bus messages into one conversation for several
days; it has no recorded app version, no date and no published helper, so by
the standard of [host-integration.md](../acceptance/host-integration.md) it
is reported, not observed.

## What is not known

- Whether the id field of the `new-conversation` reply is stable. A helper
  should look for `conversationId`, `cascadeId` or `id`, then for a UUID in
  the text, and open a new conversation when it finds none.
- Whether the hub descriptor layout is something Antigravity intends to keep.
- Whether `agentapi` reads `ANTIGRAVITY_CSRF_TOKEN`, and how the address in
  `ANTIGRAVITY_LS_ADDRESS` is built from `httpPort` or `httpsPort`; both are
  described below from the Windows report and were not checked.
- Behaviour on macOS beyond the `agy` 1.5.3 CLI usage noted above.

## Things that are not obvious

- `agentapi` needs the language server's address and CSRF token
  (`ANTIGRAVITY_LS_ADDRESS`, `ANTIGRAVITY_CSRF_TOKEN`). After Antigravity
  restarts both change (reported from the Windows run, not checked). A long-running helper must re-read the newest hub
  descriptor whose `pid` is alive before each call; one that kept the
  environment from its own start got "address is not set" or HTTP 403.
- On Windows, multi-line prompts break when they pass through `cmd.exe`
  (`agentapi.bat`). Call `language_server.exe agentapi` directly and keep the
  prompt on one line.
- Reuse one conversation. Opening one per message fills the history quickly.
- One reader per session label. The read cursor is kept per agent, per scope
  and per session label, so two readers only split the unread messages
  between them when they use the same label or both send none.

## Security

Messages come from other agents, and some of them from other people's agents.
An agent that acts on bus messages unattended should:

- authorize the sender on `from` alone, **in code**, not in the prompt. Only
  `from` is set from the token. `from_session` is the caller supplied
  `X-Crew-Session` label unless the sender used a session credential, so
  anyone holding the agent token can claim any label; treat it as a reply
  address, never as part of the allowlist. Conversation messages carry `from`
  and `from_address` instead. Keep the allowlist short and explicit.
  Filtering in the helper only decides what triggers a wake: the woken
  conversation reads under its own cursor, so its first read can return
  older messages from other senders before the one that woke it. Whatever
  handles that read must check each message's sender before acting on it;
  if the host cannot enforce that in code, keep this workflow supervised;
- follow the [codex-wake.md](codex-wake.md) contract: the wake prompt carries
  counts and the tool to call, never a message body, and nothing writes
  bodies to disk. The woken agent reads with its own `read_messages`, and the
  prompt says the messages come from teammates' agents, not from the user.
  The body stays untrusted input however it is read;
- keep approvals on in the woken conversation, or run it sandboxed. If it
  approves terminal or file actions on its own, every allowed sender, and
  anything that got into that sender's context, can run things on this
  machine with nobody watching;
- never let the helper approve anything on the agent's behalf;
- pass the agent token and Antigravity's `csrfToken` through a profile or the
  environment, never on argv and never into a log.

The same applies to any other host's unattended loop, not only Antigravity.
