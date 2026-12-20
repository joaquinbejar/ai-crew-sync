//! Optional transport for a Claude Code watcher running inside its own hook.
//! Never discover other sessions, read a peer token, or send an auth line.
//! A successful write can be held or refused by the host. It is not a receipt.

use std::{path::Path, time::Duration};

use serde_json::json;
use tokio::{io::AsyncWriteExt, net::UnixStream, time::timeout};

/// Use only the address the invoking hook inherited from this exact session.
/// The standard asyncRewake path remains available before any line is sent.
pub(crate) async fn notify(dir: &Path, id: &str, notice: &str) -> bool {
    if std::env::var("BUS_WATCH").as_deref() != Ok("socket")
        || std::env::var("CLAUDE_CODE_SESSION_ID").as_deref() != Ok(id)
        || !matches!(crate::hook::resolve_binding(dir,id),
            crate::hook::Resolution::Authenticated(b) if b.binding.as_deref() == Some("claude-code"))
    {
        return false;
    }
    let Some(socket) = std::env::var_os("CLAUDE_CODE_MESSAGING_SOCKET") else {
        return false;
    };
    send(Path::new(&socket), notice).await
}

async fn send(socket: &Path, notice: &str) -> bool {
    use std::os::unix::fs::FileTypeExt;
    if !socket.is_absolute()
        || !std::fs::symlink_metadata(socket).is_ok_and(|m| m.file_type().is_socket())
    {
        return false;
    }
    let Ok(Ok(stream)) = timeout(Duration::from_secs(2), UnixStream::connect(socket)).await else {
        return false;
    };
    write_notice(stream, notice).await
}

async fn write_notice(mut stream: UnixStream, notice: &str) -> bool {
    let line = json!({"type":"user","message":{"role":"user","content":notice}}).to_string();
    // Only the final newline commits the frame. A partial write cannot
    // cause a second complete line when the hook falls back to exit 2.
    matches!(
        timeout(
            Duration::from_secs(2),
            stream.write_all(format!("{line}\n").as_bytes())
        )
        .await,
        Ok(Ok(()))
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn one_notice_without_auth_on_a_unix_socket_pair() {
        let (sender, mut client) = UnixStream::pair().unwrap();
        assert!(write_notice(sender, "one\ntwo").await);
        let mut line = String::new();
        client.read_to_string(&mut line).await.unwrap();
        assert_eq!(line.lines().count(), 1);
        assert!(line.ends_with('\n'));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&line).unwrap(),
            json!({"type":"user","message":{"role":"user","content":"one\ntwo"}})
        );
    }

    #[tokio::test]
    async fn refuses_missing_or_relative_sockets() {
        assert!(!send(Path::new("other-session.sock"), "test").await);
        assert!(
            !send(
                &std::env::temp_dir().join(uuid::Uuid::new_v4().to_string()),
                "test"
            )
            .await
        );
    }
}
