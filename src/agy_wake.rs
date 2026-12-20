//! A single opt-in Antigravity worker. Own both ends of a private stdio
//! transport and accept only the new conversation named by its init event.
//! An existing interactive terminal can have another writer, so never attach.

use std::{path::Path, process::Stdio, time::Duration};

use anyhow::{Context, bail, ensure};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{ChildStdin, ChildStdout, Command},
    time::{Instant, sleep, timeout},
};
use uuid::Uuid;

use crate::{
    context::Binding,
    hook::{self, WatchState},
};

pub const WAKE_LABEL: &str = "agy-stream";
const MAX_EVENT: u64 = 8 * 1024 * 1024;
const TURN_LIMIT: Duration = Duration::from_secs(1800);
const START: &str = "Call only the ai-crew-sync session_status tool once to bind this new window. Do not fetch messages or perform work. Finish this turn and wait for an ACS notice.";

struct Stream {
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl Stream {
    async fn send(&mut self, text: &str) -> anyhow::Result<()> {
        let mut line = serde_json::to_vec(&json!({"event":"user","message":{"content":text}}))?;
        line.push(b'\n');
        self.input.write_all(&line).await?;
        self.input.flush().await?;
        Ok(())
    }

    // Only the envelope matters. A tool event or final response can carry
    // private text, so never log the line or forward a parser diagnostic.
    async fn result(&mut self, expected: Option<Uuid>) -> anyhow::Result<Uuid> {
        let mut id = expected;
        let mut line = Vec::new();
        loop {
            line.clear();
            let n = (&mut self.output)
                .take(MAX_EVENT + 1)
                .read_until(b'\n', &mut line)
                .await?;
            ensure!(
                n != 0,
                "agy closed its stream before a result. Check agy login and plugin setup"
            );
            ensure!(
                n as u64 <= MAX_EVENT && line.ends_with(b"\n"),
                "invalid or oversized agy event"
            );
            let event: Value = serde_json::from_slice(&line)
                .map_err(|_| anyhow::anyhow!("invalid agy JSON event"))?;
            id = observe(&event, id)?;
            if event["event"] == "result" {
                ensure!(
                    event["result"]["status"] == "SUCCESS",
                    "agy reported an unsuccessful turn. Check permissions and the ACS plugin"
                );
                return id.context("agy did not identify its conversation");
            }
        }
    }
}

fn observe(event: &Value, mut id: Option<Uuid>) -> anyhow::Result<Option<Uuid>> {
    let kind = event["event"].as_str().context("missing agy event type")?;
    ensure!(
        kind != "error",
        "agy reported an error. Check login, quota and plugin setup"
    );
    ensure!(
        (id.is_none() && kind == "init") || (id.is_some() && kind != "init"),
        "expected one agy init event before turn data"
    );
    for data in [event, &event[kind]] {
        if let Some(raw) = data.get("conversation_id") {
            let found = raw
                .as_str()
                .and_then(|s| s.parse::<Uuid>().ok())
                .context("invalid agy conversation id")?;
            ensure!(
                id.is_none_or(|prior| prior == found),
                "agy changed conversations. Stopping this worker"
            );
            id = Some(found);
        }
    }
    ensure!(id.is_some(), "missing agy conversation id");
    if kind == "result" {
        ensure!(
            event["result"].get("conversation_id").is_some()
                || event.get("conversation_id").is_some(),
            "unaddressed agy result"
        );
    }
    Ok(id)
}

fn bound(dir: &Path, id: &str) -> anyhow::Result<Binding> {
    let hook::Resolution::Authenticated(b) = hook::resolve_binding(dir, id) else {
        bail!(
            "no live authenticated ACS binding for this agy worker. Install the ACS plugin and configure a local profile"
        );
    };
    ensure!(
        b.binding.as_deref() == Some("antigravity") && b.session_id.is_some() && b.epoch.is_some(),
        "expected the agy conversation's own Antigravity binding. Remove any host-session override"
    );
    Ok(*b)
}

fn check_owner(dir: &Path, id: &str, initial: &Binding) -> anyhow::Result<()> {
    let current = bound(dir, id)?;
    ensure!(
        current.session_id == initial.session_id
            && current.epoch == initial.epoch
            && current.mcp_url == initial.mcp_url
            && current.team == initial.team
            && current.agent == initial.agent,
        "the agy window changed identity or resumed elsewhere. Stopping this worker"
    );
    Ok(())
}

async fn heartbeat(binding: &Binding, fields: Value) {
    if hook::call_as_window(binding, "heartbeat", fields)
        .await
        .is_err()
    {
        tracing::warn!("could not update the agy wake announcement");
    }
}

async fn serve(
    dir: &Path,
    id: Uuid,
    b: &Binding,
    stream: &mut Stream,
    max_turns: u32,
    owner: &str,
) -> anyhow::Result<()> {
    let key = id.to_string();
    // Fresh conversation only. Include anything that arrived during bootstrap.
    let mut mark = WatchState::default();
    let mut remaining = max_turns;
    loop {
        check_owner(dir, &key, b)?;
        heartbeat(
            b,
            json!({
                "refresh_only": true, "wake": WAKE_LABEL,
                "wake_ttl_seconds": 180, "wake_token": owner
            }),
        )
        .await;
        let reading = match hook::pending_for_window(b).await {
            Ok(r) => r,
            Err(_) => {
                tracing::warn!("could not read the agy inbox. Retrying in 30 seconds");
                sleep(Duration::from_secs(30)).await;
                continue;
            }
        };
        let (wake, next) = hook::watch_step(&mark, reading);
        mark = next;
        if !wake {
            let start = Instant::now();
            let wait = hook::call_as_window(
                b,
                "wait_for_updates",
                json!({"timeout_seconds":50,"kinds":["message"],"scope":"inbox"}),
            )
            .await;
            if wait.is_err() {
                sleep(Duration::from_secs(30)).await;
            } else if start.elapsed() < Duration::from_secs(2) {
                sleep(Duration::from_secs(5)).await;
            }
            continue;
        }
        // Coalesce a burst. Recheck the window after every long wait.
        sleep(Duration::from_secs(2)).await;
        if let Ok(now) = hook::pending_for_window(b).await {
            mark = hook::watch_step(&mark, now).1;
        }
        if mark.direct == 0 && mark.inbox == 0 {
            continue;
        }
        check_owner(dir, &key, b)?;
        let text = hook::wake_text(mark.direct, mark.inbox);
        if stream.send(&text).await.is_err() {
            heartbeat(b, json!({"refresh_only":true,"wake_result":"failed"})).await;
            bail!("agy input closed. Check the conversation before starting a new worker");
        }
        heartbeat(b, json!({"refresh_only":true,"wake":"","wake_token":owner})).await;
        // Never replay an ambiguous write. The next prompt must wait for this
        // result, even if another DM arrives during the turn.
        let outcome = timeout(TURN_LIMIT, stream.result(Some(id))).await;
        check_owner(dir, &key, b)?;
        if !matches!(outcome, Ok(Ok(_))) {
            heartbeat(b, json!({"refresh_only":true,"wake_result":"failed"})).await;
        }
        outcome.context("agy turn timed out. Check the conversation")??;
        heartbeat(b, json!({"refresh_only":true,"wake_result":"confirmed"})).await;
        remaining -= 1;
        if remaining == 0 {
            return Ok(());
        }
    }
}

/// Launch a fresh, bounded worker. A deadline or stop also cancels startup.
pub async fn run(dir: &Path, max_secs: u64, max_turns: u32) -> anyhow::Result<()> {
    ensure!(
        max_turns > 0 && (1..=86400).contains(&max_secs),
        "use a positive turn count and 1-86400 seconds"
    );
    let mut child = Command::new("agy")
        .args([
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
        ])
        .env_remove("BUS_TOKEN")
        .env_remove("BUS_HOST_SESSION")
        .env_remove("ANTIGRAVITY_CONVERSATION_ID")
        .env_remove("CLAUDE_CODE_SESSION_ID")
        .env_remove("CLAUDE_CODE_MESSAGING_TOKEN")
        .env_remove("CLAUDE_CODE_MESSAGING_SOCKET")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .context("could not launch agy. Install Antigravity CLI on PATH")?;
    let mut stream = Stream {
        input: child.stdin.take().context("missing agy stdin")?,
        output: BufReader::new(child.stdout.take().context("missing agy stdout")?),
    };
    let mut binding = None;
    let owner = Uuid::new_v4().to_string();
    let result = tokio::select! {
        r = async {
            stream.send(START).await?;
            let id = timeout(Duration::from_secs(120), stream.result(None))
                .await.context("agy startup timed out. Verify the ACS plugin")??;
            let b = binding.insert(bound(dir, &id.to_string())?);
            tracing::info!(conversation = %id, max_turns, "agy worker bound");
            serve(dir, id, b, &mut stream, max_turns, &owner).await
        } => r,
        _ = child.wait() => Err(anyhow::anyhow!("agy exited. Check login and the ACS profile")),
        _ = sleep(Duration::from_secs(max_secs)) => Ok(()),
        _ = crate::codex_wake::stop_signal() => Ok(()),
    };
    if let Some(b) = binding {
        heartbeat(
            &b,
            json!({"refresh_only":true,"wake":"","wake_token":owner}),
        )
        .await;
    }
    drop(stream);
    if timeout(Duration::from_secs(3), child.wait()).await.is_err() {
        child.kill().await.context("could not stop agy")?;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_one_conversation_per_stream() {
        let id = Uuid::new_v4();
        let init = json!({"event":"init","conversation_id": id});
        assert_eq!(observe(&init, None).unwrap(), Some(id));
        assert!(observe(&init, Some(id)).is_err());
        let next = json!({"event":"result","result":{"conversation_id":id,"status":"SUCCESS"}});
        assert_eq!(observe(&next, Some(id)).unwrap(), Some(id));
        assert!(observe(&next, None).is_err());
        assert!(observe(&next, Some(Uuid::new_v4())).is_err());
        assert!(observe(&json!({"event":"result"}), Some(id)).is_err());
        assert!(observe(&json!({"event":"error","error":"private text"}), Some(id)).is_err());
    }
}
