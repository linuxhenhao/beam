//! Herdr Core (`hc`) adopt backend (`HerdrCoreObserveBackend`).
//!
//! Observes and drives an existing user-owned `hc` terminal without ever
//! spawning a replacement CLI or killing the terminal on detach/close.
//! Input submits atomically via `hc send --force` (through
//! [`SessionBackend::send_message_atomic`] and [`SessionBackend::raw_input`]),
//! while interactive keystrokes go through `hc keys`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Result, bail};
use async_trait::async_trait;
use tokio::sync::broadcast;
use tracing::info;

use super::{SessionBackend, SpawnOpts};

pub(crate) mod cli;
pub(crate) mod observe;

use cli::{terminal_get, terminal_keys, terminal_read_visible, terminal_send};

/// Adopt-only backend for a user-owned `herdr-core` (`hc`) terminal.
#[derive(Debug)]
pub struct HerdrCoreObserveBackend {
    terminal: String,
    child_pid: Option<u32>,
    data_tx: broadcast::Sender<String>,
    observe_started: AtomicBool,
    observe_stop: Arc<AtomicBool>,
}

impl HerdrCoreObserveBackend {
    pub fn new(terminal: String, child_pid: Option<u32>) -> Self {
        let (data_tx, _) = broadcast::channel(512);
        Self {
            terminal,
            child_pid,
            data_tx,
            observe_started: AtomicBool::new(false),
            observe_stop: Arc::new(AtomicBool::new(false)),
        }
    }

    fn start_observe(&self) {
        if self.observe_started.swap(true, Ordering::SeqCst) {
            return;
        }
        let target = self.terminal.clone();
        let tx = self.data_tx.clone();
        let stop = self.observe_stop.clone();
        info!(terminal = %target, "starting herdr-core observe");
        tokio::spawn(async move {
            observe::run_herdr_core_observe(target, tx, stop).await;
        });
    }
}

fn map_special_key(key: &str) -> Result<&str> {
    match key {
        "Enter" => Ok("enter"),
        "Down" => Ok("down"),
        "Up" => Ok("up"),
        "Left" => Ok("left"),
        "Right" => Ok("right"),
        "PageUp" => Ok("pageup"),
        "PageDown" => Ok("pagedown"),
        "M-Enter" => Ok("alt+enter"),
        "Tab" => Ok("tab"),
        "Space" => Ok("space"),
        "Escape" | "Esc" => Ok("esc"),
        "C-c" => Ok("ctrl+c"),
        other if other.chars().count() == 1 => Ok(other),
        other => bail!("unsupported special key for herdr-core backend: {}", other),
    }
}

#[async_trait]
impl SessionBackend for HerdrCoreObserveBackend {
    async fn spawn(&self, _bin: &str, _args: &[String], _opts: SpawnOpts) -> Result<()> {
        self.start_observe();
        Ok(())
    }

    async fn send_text(&self, text: &str) -> Result<()> {
        terminal_send(&self.terminal, text).await
    }

    async fn send_enter(&self) -> Result<()> {
        terminal_keys(&self.terminal, &["enter"]).await
    }

    async fn send_special_keys(&self, keys: &[String]) -> Result<()> {
        let mut mapped = Vec::with_capacity(keys.len());
        for key in keys {
            mapped.push(map_special_key(key.as_str())?);
        }
        terminal_keys(&self.terminal, &mapped).await
    }

    async fn paste_text(&self, text: &str) -> Result<()> {
        terminal_send(&self.terminal, text).await
    }

    async fn write_raw(&self, text: &str) -> Result<()> {
        terminal_send(&self.terminal, text).await
    }

    async fn raw_input(&self, text: &str) -> Result<()> {
        terminal_send(&self.terminal, text).await
    }

    async fn send_message_atomic(&self, text: &str) -> Option<Result<()>> {
        Some(terminal_send(&self.terminal, text).await)
    }

    async fn capture_viewport(&self) -> Result<String> {
        Ok(terminal_read_visible(&self.terminal)
            .await?
            .replace('\n', "\r\n"))
    }

    async fn capture_current_screen(&self) -> Result<String> {
        self.capture_viewport().await
    }

    async fn is_alive(&self) -> Result<bool> {
        match terminal_get(&self.terminal).await {
            Ok(Some(term)) => Ok(term.is_live()),
            Ok(None) => Ok(false),
            Err(_) => Ok(true), // unknown/probe failure -> alive
        }
    }

    async fn child_pid(&self) -> Result<Option<u32>> {
        if let Ok(Some(term)) = terminal_get(&self.terminal).await
            && let Some(pid) = term.effective_pid()
            && let Ok(pid) = u32::try_from(pid)
        {
            return Ok(Some(pid));
        }
        Ok(self.child_pid)
    }

    async fn kill(&self) -> Result<()> {
        self.observe_stop.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn destroy_session(&self) -> Result<()> {
        // Adopt-only: never kill a user-owned herdr-core terminal.
        Ok(())
    }

    async fn cursor_position(&self) -> Result<Option<(u16, u16)>> {
        Ok(None)
    }

    fn subscribe(&self) -> broadcast::Receiver<String> {
        self.data_tx.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_special_keys_for_hc() {
        assert_eq!(map_special_key("Enter").unwrap(), "enter");
        assert_eq!(map_special_key("M-Enter").unwrap(), "alt+enter");
        assert_eq!(map_special_key("PageUp").unwrap(), "pageup");
        assert_eq!(map_special_key("C-c").unwrap(), "ctrl+c");
        assert_eq!(map_special_key("1").unwrap(), "1");
        assert!(map_special_key("UnknownKey").is_err());
    }

    #[cfg(unix)]
    fn path_lock() -> &'static std::sync::Mutex<()> {
        static LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| std::sync::Mutex::new(()))
    }

    #[cfg(unix)]
    #[test]
    fn observe_backend_drives_fake_hc_shim() {
        let _guard = path_lock().lock().unwrap();
        let old_path = std::env::var_os("PATH").unwrap_or_default();
        let state = std::env::temp_dir().join(format!("fake-hc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&state);
        let bin_dir = state.join("bin");
        std::fs::create_dir_all(&bin_dir).expect("bin dir");
        let shim = bin_dir.join("hc");
        std::fs::write(
            &shim,
            format!(
                r#"#!/bin/sh
STATE="{state}"
sub="$1"; shift
case "$sub" in
  get)
    if [ -f "$STATE/finished" ]; then
      printf '{{"address":"t7","state":"finished","status":null,"pid":99,"cwd":"/repo","foreground":null}}\n'
    else
      printf '{{"address":"t7","state":"live","status":"idle","pid":99,"cwd":"/repo","foreground":{{"pid":1234,"name":"codex","argv":["codex"],"cwd":"/repo"}}}}\n'
    fi
    ;;
  read)
    printf '{{"complete":true,"how":"screen","text":"line1\\nline2"}}\n'
    ;;
  send)
    printf '%s\n' "$@" >> "$STATE/send.log"
    printf '{{"started":true,"status":"working","turn":1}}\n'
    ;;
  keys)
    printf '%s\n' "$@" >> "$STATE/keys.log"
    printf '{{"status":"idle","turn":1}}\n'
    ;;
  events)
    printf '{{"seq":1,"terminals":[]}}\n'
    ;;
esac
"#,
                state = state.display()
            ),
        )
        .expect("write shim");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755))
                .expect("chmod shim");
        }
        unsafe {
            std::env::set_var(
                "PATH",
                format!("{}:{}", bin_dir.display(), old_path.to_string_lossy()),
            );
        }

        let rt = tokio::runtime::Runtime::new().expect("rt");
        rt.block_on(async {
            let backend = HerdrCoreObserveBackend::new("t7".to_string(), Some(99));
            backend
                .spawn(
                    "",
                    &[],
                    SpawnOpts {
                        cwd: "/repo".to_string(),
                        cols: 160,
                        rows: 50,
                        env: Vec::new(),
                    },
                )
                .await
                .expect("spawn observe");
            assert!(backend.is_alive().await.unwrap());
            assert_eq!(backend.child_pid().await.unwrap(), Some(1234));
            assert_eq!(backend.capture_viewport().await.unwrap(), "line1\r\nline2");

            backend
                .send_message_atomic("-hello\nworld")
                .await
                .expect("atomic supported")
                .expect("atomic send ok");
            let send_log = std::fs::read_to_string(state.join("send.log")).unwrap();
            assert!(send_log.contains("--force"));
            assert!(send_log.contains("-hello\nworld"));

            backend
                .send_special_keys(&["Down".to_string(), "Enter".to_string()])
                .await
                .unwrap();
            let keys_log = std::fs::read_to_string(state.join("keys.log")).unwrap();
            assert!(keys_log.contains("down"));
            assert!(keys_log.contains("enter"));

            std::fs::write(state.join("finished"), "").unwrap();
            assert!(!backend.is_alive().await.unwrap());

            // destroy_session is a no-op for adopted herdr-core terminals.
            backend.destroy_session().await.unwrap();
            backend.kill().await.unwrap();
        });

        unsafe {
            std::env::set_var("PATH", old_path);
        }
        let _ = std::fs::remove_dir_all(&state);
    }
}
