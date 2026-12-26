//! Cross-platform binary discovery and platform-optimized environment helpers
//! for `herdr-core` (`hc`).

use std::ffi::OsString;
use std::path::{Path, PathBuf};

/// Resolve the `hc` / `herdr-core` executable across platforms:
/// 1. `PATH` (all platforms)
/// 2. `HC_INSTALL_DIR` (all platforms)
/// 3. Platform-specific default install locations (for service managers such
///    as systemd or launchd that strip user binary directories from `PATH`).
pub fn resolve_hc_bin() -> Option<OsString> {
    let mut dirs = Vec::new();
    if let Some(path_var) = std::env::var_os("PATH") {
        dirs.extend(std::env::split_paths(&path_var));
    }
    if let Some(install_dir) = std::env::var_os("HC_INSTALL_DIR").filter(|s| !s.is_empty()) {
        dirs.push(PathBuf::from(install_dir));
    }
    append_platform_hc_dirs(&mut dirs);
    find_hc_in_dirs(&dirs, std::env::consts::EXE_SUFFIX)
}

fn append_platform_hc_dirs(dirs: &mut Vec<PathBuf>) {
    #[cfg(unix)]
    if let Some(home) = std::env::var_os("HOME").filter(|s| !s.is_empty()) {
        dirs.push(PathBuf::from(&home).join(".local").join("bin"));
    }

    #[cfg(target_os = "macos")]
    {
        dirs.push(PathBuf::from("/opt/homebrew/bin"));
        dirs.push(PathBuf::from("/usr/local/bin"));
        if let Some(home) = std::env::var_os("HOME").filter(|s| !s.is_empty()) {
            dirs.push(
                PathBuf::from(home)
                    .join(".local")
                    .join("share")
                    .join("herdr-core")
                    .join("active")
                    .join("Herdr Core.app")
                    .join("Contents")
                    .join("MacOS"),
            );
        }
    }

    #[cfg(target_os = "windows")]
    {
        if let Some(local_app_data) = std::env::var_os("LOCALAPPDATA").filter(|s| !s.is_empty()) {
            dirs.push(PathBuf::from(local_app_data).join("herdr-core").join("bin"));
        }
        if let Some(profile) = std::env::var_os("USERPROFILE").filter(|s| !s.is_empty()) {
            dirs.push(PathBuf::from(profile).join(".local").join("bin"));
        }
    }
}

/// Search `dirs` in priority order (`hc` before `herdr-core` within each dir).
pub(crate) fn find_hc_in_dirs(dirs: &[PathBuf], suffix: &str) -> Option<OsString> {
    for dir in dirs {
        for name in ["hc", "herdr-core"] {
            let candidate = dir.join(format!("{name}{suffix}"));
            if is_executable_file(&candidate) {
                return Some(candidate.into_os_string());
            }
        }
    }
    None
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

#[cfg(target_os = "linux")]
fn linux_runtime_dir_from_proc() -> Option<PathBuf> {
    use std::os::unix::fs::MetadataExt;
    let uid = std::fs::metadata("/proc/self").ok()?.uid();
    let dir = PathBuf::from(format!("/run/user/{uid}"));
    dir.join("herdr-core").is_dir().then_some(dir)
}

/// Linux-only optimization for system-level systemd services (`beam.service`)
/// where `XDG_RUNTIME_DIR` is not set: returns `/run/user/{uid}` when
/// `/run/user/{uid}/herdr-core` exists so `hc` connects to the user's running
/// core instead of spawning a separate one.
#[cfg(target_os = "linux")]
pub fn linux_xdg_runtime_dir_fallback() -> Option<PathBuf> {
    if std::env::var_os("HC_SOCKET").is_some() || std::env::var_os("XDG_RUNTIME_DIR").is_some() {
        return None;
    }
    linux_runtime_dir_from_proc()
}

#[cfg(not(target_os = "linux"))]
pub fn linux_xdg_runtime_dir_fallback() -> Option<PathBuf> {
    None
}

#[cfg(any(target_os = "linux", test))]
fn linux_socket_candidates(
    session: &str,
    runtime_dir: Option<&Path>,
    state_dir: Option<&Path>,
) -> Vec<PathBuf> {
    let sock_name = format!("{session}.sock");
    let mut out = Vec::new();
    if let Some(dir) = runtime_dir {
        out.push(dir.join("herdr-core").join(&sock_name));
    }
    if let Some(dir) = state_dir {
        out.push(dir.join("herdr-core").join(session).join(&sock_name));
    }
    out
}

/// Whether `/adopt` discovery should run `hc ls --json`.
///
/// On Linux, `hc` auto-starts a core if none is running; checking the socket
/// first avoids waking an idle `hc` server during `/adopt` list. On macOS
/// and Windows, returns `true` unless `HC_SOCKET` explicitly points to a
/// missing path.
pub fn should_probe_hc_list() -> bool {
    if let Some(sock) = std::env::var_os("HC_SOCKET").filter(|s| !s.is_empty()) {
        return Path::new(&sock).exists();
    }
    #[cfg(target_os = "linux")]
    {
        let session = std::env::var("HC_SESSION")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "default".to_string());
        let runtime_dir = std::env::var_os("XDG_RUNTIME_DIR")
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .or_else(linux_runtime_dir_from_proc);
        let state_dir = std::env::var_os("XDG_STATE_HOME")
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var_os("HOME")
                    .filter(|s| !s.is_empty())
                    .map(|h| PathBuf::from(h).join(".local").join("state"))
            });
        linux_socket_candidates(&session, runtime_dir.as_deref(), state_dir.as_deref())
            .into_iter()
            .any(|path| path.exists())
    }
    #[cfg(not(target_os = "linux"))]
    {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn touch_exec(path: &Path) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, b"#!/bin/sh\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }

    #[test]
    fn find_hc_in_dirs_prefers_earlier_dirs_and_hc_over_herdr_core() {
        let root = std::env::temp_dir().join(format!("beam-hc-dirs-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let dir1 = root.join("dir1");
        let dir2 = root.join("dir2");

        // A directory named `hc` must be skipped, and dir1's `herdr-core` must
        // beat dir2's `hc` because earlier directories have higher priority.
        std::fs::create_dir_all(dir1.join("hc")).unwrap();
        let dir1_core = dir1.join("herdr-core");
        let dir2_hc = dir2.join("hc");
        touch_exec(&dir1_core);
        touch_exec(&dir2_hc);

        assert_eq!(
            find_hc_in_dirs(&[dir1.clone(), dir2.clone()], ""),
            Some(dir1_core.into_os_string())
        );

        // Within the same directory, `hc` wins over `herdr-core`.
        let dir2_core = dir2.join("herdr-core");
        touch_exec(&dir2_core);
        assert_eq!(
            find_hc_in_dirs(std::slice::from_ref(&dir2), ""),
            Some(dir2_hc.into_os_string())
        );

        // Executable suffix is honored (e.g. `.exe` on Windows).
        let dir1_exe = dir1.join("hc.exe");
        touch_exec(&dir1_exe);
        assert_eq!(
            find_hc_in_dirs(&[dir1, dir2], ".exe"),
            Some(dir1_exe.into_os_string())
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn linux_socket_candidates_covers_runtime_and_state_dirs() {
        let runtime = Path::new("/run/user/1000");
        let state = Path::new("/home/u/.local/state");
        assert_eq!(
            linux_socket_candidates("default", Some(runtime), Some(state)),
            vec![
                PathBuf::from("/run/user/1000/herdr-core/default.sock"),
                PathBuf::from("/home/u/.local/state/herdr-core/default/default.sock"),
            ]
        );
        assert_eq!(
            linux_socket_candidates("my-sess", Some(runtime), Some(state)),
            vec![
                PathBuf::from("/run/user/1000/herdr-core/my-sess.sock"),
                PathBuf::from("/home/u/.local/state/herdr-core/my-sess/my-sess.sock"),
            ]
        );
    }
}
