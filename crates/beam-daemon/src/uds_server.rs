use std::path::PathBuf;

use anyhow::Result;
use axum::Router;
use tokio::sync::watch;

#[cfg(unix)]
pub(crate) struct UdsListenerGuard {
    listener: tokio::net::UnixListener,
    path: PathBuf,
}

#[cfg(not(unix))]
pub(crate) struct UdsListenerGuard;

#[cfg(unix)]
pub(crate) fn bind(path: PathBuf) -> Result<UdsListenerGuard> {
    use std::os::unix::fs::PermissionsExt;

    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if path.exists() {
        let _ = std::fs::remove_file(&path);
    }
    let listener = tokio::net::UnixListener::bind(&path)?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
    Ok(UdsListenerGuard { listener, path })
}

#[cfg(not(unix))]
pub(crate) fn bind(_path: PathBuf) -> Result<UdsListenerGuard> {
    Ok(UdsListenerGuard)
}

#[cfg(unix)]
pub(crate) async fn serve(
    guard: UdsListenerGuard,
    app: Router,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    tracing::info!(
        "beam daemon listening on unix socket {}",
        guard.path.display()
    );
    axum::serve(guard.listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown.wait_for(|done| *done).await;
        })
        .await?;
    let _ = tokio::fs::remove_file(&guard.path).await;
    Ok(())
}

#[cfg(not(unix))]
pub(crate) async fn serve(
    _guard: UdsListenerGuard,
    _app: Router,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let _ = shutdown.wait_for(|done| *done).await;
    Ok(())
}
